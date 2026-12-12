import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { copyFile, mkdtemp, rm, rmdir } from 'node:fs/promises';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

const listen = async (server) => {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
};

const sse = (type, fields = {}) => `data: ${JSON.stringify({ type, ...fields })}\n\n`;

test('preserves a UTF-8 character split across SSE commit after a retry', { timeout: 12000 }, async (t) => {
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-test-'));
  const relayScript = join(work, 'codex_retry_relay.mjs');
  let relay;
  let relayExited;
  let finishResponse;
  let attempts = 0;
  let stdout = '';
  const expected = Buffer.from(
    sse('response.created', { response: { id: 'resp_utf8_test' } }) +
    sse('response.output_item.added') +
    sse('response.output_text.delta', { delta: 'Проверка €' }) +
    sse('response.completed', { response: { id: 'resp_utf8_test' } }),
  );
  const split = expected.indexOf(Buffer.from('€')) + 1;
  const upstream = http.createServer(async (req, res) => {
    for await (const _ of req) { /* drain the request */ }
    res.setHeader('content-type', 'text/event-stream');
    if (++attempts === 1) {
      res.end(sse('response.metadata') + sse('error', { error: { code: 'server_is_overloaded' } }));
      return;
    }
    finishResponse = () => res.end(expected.subarray(split));
    res.write(expected.subarray(0, split));
  });

  t.after(async () => {
    if (relay) { relay.kill(); await relayExited; }
    if (upstream.listening) {
      upstream.closeAllConnections();
      await new Promise((resolve) => upstream.close(resolve));
    }
    await rm(join(work, 'relay_policy.mjs'), { force: true });
    await rm(join(work, 'relay_ui.mjs'), { force: true });
    await rm(relayScript, { force: true });
    await rm(join(work, 'relay.log'), { force: true });
    await rm(join(work, 'relay.pid'), { force: true });   // left behind when the relay is killed by a signal
    await rmdir(work);
  });

  await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
  await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
  await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), relayScript);
  const upstreamPort = await listen(upstream);
  const reservation = http.createServer();
  const relayPort = await listen(reservation);
  await new Promise((resolve) => reservation.close(resolve));
  relay = spawn(process.execPath, [relayScript, '--port', String(relayPort), '--up',
    `http://127.0.0.1:${upstreamPort}`, '--max', '2', '--hold', '5'], { windowsHide: true });
  relayExited = once(relay, 'exit');
  relay.stdout.on('data', (chunk) => { stdout += chunk; });
  relay.stderr.on('data', (chunk) => { stdout += chunk; });
  const ready = `relay listening on 127.0.0.1:${relayPort}`;
  for (let i = 0; i < 100 && !stdout.includes(ready) && relay.exitCode === null; i++) await delay(20);
  assert.ok(stdout.includes(ready), stdout);

  const result = await new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port: relayPort, method: 'POST', path: '/responses' }, (res) => {
      const chunks = [];
      res.once('data', () => finishResponse?.());
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('end', () => resolve({ status: res.statusCode, bytes: Buffer.concat(chunks) }));
      res.on('error', reject);
    });
    req.setTimeout(8000, () => req.destroy(new Error('test request timed out')));
    req.on('error', reject);
    req.end('{"model":"test"}');
  });

  assert.equal(attempts, 2);
  assert.equal(result.status, 200);
  assert.equal(result.bytes.toString('utf8'), expected.toString('utf8'));
  assert.deepEqual(result.bytes, expected);
  const summaryLines = () => stdout.split('\n').slice(0, -1).filter((line) => line.includes(' request_summary '));
  for (let i = 0; i < 50 && summaryLines().length === 0; i++) await delay(20);
  const summaries = summaryLines();
  assert.equal(summaries.length, 1);
  const summary = JSON.parse(summaries[0].split(' request_summary ')[1]);
  assert.equal(summary.attempts, 2);
  assert.equal(summary.response_id, 'resp_utf8_test');
  assert.equal(summary.response_completed, true);
  assert.equal(summary.outcome, 'completed');
});
