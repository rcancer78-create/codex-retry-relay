// Behaviour tests for codex_retry_relay.mjs against a fake upstream.
// Run: node --test            (from D:\work\Relay; needs only Node 22, no packages)
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import http from 'node:http';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

const sse = (type, fields = {}) => `data: ${JSON.stringify({ type, ...fields })}\n\n`;
const OVERLOAD = 'event: error\n' + `data: ${JSON.stringify({ type: 'error', sequence_number: 3,
  error: { message: 'Our servers are currently overloaded. Please try again later.', type: 'service_unavailable_error', code: 'server_is_overloaded' } })}\n\n`;
const OK = sse('response.output_item.added') + sse('response.output_text.delta', { delta: 'ok' }) +
  sse('response.completed', { response: { id: 'resp_ok' } });

const listen = async (server) => { server.listen(0, '127.0.0.1'); await once(server, 'listening'); return server.address().port; };
const freePort = async () => { const s = http.createServer(); const p = await listen(s); await new Promise((r) => s.close(r)); return p; };

// starts a fake upstream with the given handler and a relay in front of it
async function setup(t, handler, relayArgs = []) {
  const work = await mkdtemp(new URL('./.relay-scn-', import.meta.url));
  const script = join(work, 'codex_retry_relay.mjs');
  await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
  await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
  await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
  const upstream = { count: 0, requests: [] };
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const raw = Buffer.concat(chunks);
    const body = raw.toString();
    upstream.count++;
    upstream.requests.push({ method: req.method, url: req.url, headers: req.headers, body, raw });
    handler(req, res, upstream.count);
  });
  const upPort = await listen(server);
  const port = await freePort();
  const relay = spawn(process.execPath, [script, '--port', String(port), '--up', `http://127.0.0.1:${upPort}`, ...relayArgs],
    { windowsHide: true });
  let out = '';
  relay.stdout.on('data', (c) => { out += c; });
  relay.stderr.on('data', (c) => { out += c; });
  const exited = once(relay, 'exit');
  for (let i = 0; i < 150 && !out.includes('relay listening') && relay.exitCode === null; i++) await delay(20);
  assert.ok(out.includes('relay listening'), out);
  t.after(async () => {
    if (relay.exitCode === null) { relay.kill(); await exited; }
    server.closeAllConnections();
    await new Promise((r) => server.close(r));
    await rm(work, { recursive: true, force: true });
  });
  return { port, upstream, relay, log: () => out };
}

// one HTTP request to the relay; resolves with status, headers, body and whether the body ended cleanly
function request(port, { method = 'POST', path = '/responses', body = '{"model":"gpt-6.2-sol"}', headers = {}, timeout = 15000 } = {}) {
  return new Promise((resolve, reject) => {
    const t0 = Date.now();
    const req = http.request({ host: '127.0.0.1', port, method, path, headers }, (res) => {
      const chunks = [];
      let ended = false;
      let firstByteMs = null;
      res.on('data', (c) => { firstByteMs ??= Date.now() - t0; chunks.push(c); });
      res.on('end', () => { ended = true; });
      res.on('close', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString('utf8'), ended, firstByteMs }));
      res.on('error', () => {});
    });
    req.setTimeout(timeout, () => req.destroy(new Error('test request timed out')));
    req.on('error', reject);
    req.end(method === 'GET' ? undefined : body);
  });
}

test('response.metadata, then overload, then a normal answer: client sees only the answer', async (t) => {
  const { port, upstream } = await setup(t, (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created', { response: { id: `resp_${n}` } }) + sse('response.metadata'));
    res.end(n === 1 ? OVERLOAD : OK);
  });
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.equal(r.status, 200);
  assert.ok(r.body.includes('response.completed'));
  assert.ok(!r.body.includes('server_is_overloaded'));
});

test('encrypted reasoning prelude permits retry and preserves the winning prelude', async t => {
  const frame = n => sse('response.output_item.added', {
    item: { type: 'reasoning', encrypted_content: `opaque_${n}`, content: [], summary: [] },
  });
  const { port, upstream } = await setup(t, (_, res, n) => {
    res.write(sse('response.created') + frame(n));
    res.end(n === 1 ? OVERLOAD : OK);
  });
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.equal(r.status, 200);
  assert.equal(r.body, sse('response.created') + frame(2) + OK);
});

for (const [label, frame] of [
  ['visible reasoning', sse('response.output_item.added', {
    item: { type: 'reasoning', encrypted_content: 'opaque', summary: [{ type: 'summary_text', text: 'Checking' }] },
  })],
  ['a tool call', sse('response.output_item.added', { item: { type: 'function_call', name: 'test' } })],
]) {
  test(`overload after ${label} stays in the original stream`, async t => {
    const { port, upstream } = await setup(t, (_, res) => res.end(frame + OVERLOAD));
    const r = await request(port);
    assert.equal(upstream.count, 1);
    assert.equal(r.body, frame + OVERLOAD);
  });
}

test('"at capacity" inside answer text is not an overload', async (t) => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(sse('response.created') + sse('response.output_text.delta', { delta: 'Selected model is at capacity / server_is_overloaded' }) +
      sse('response.completed'));
  });
  const r = await request(port);
  assert.equal(upstream.count, 1);
  assert.ok(r.body.includes('response.completed'));
});

for (const code of ['turn_rate_limit_exceeded', 'usage_limit_reached', 'rate_limit_exceeded']) {
  test(`429 ${code} goes to the client at once with Retry-After`, async (t) => {
    const { port, upstream } = await setup(t, (req, res) => {
      res.writeHead(429, { 'content-type': 'application/json', 'retry-after': '7' });
      res.end(JSON.stringify({ error: { type: 'rate_limit_error', code, message: 'Codex is at capacity right now.' } }));
    });
    const r = await request(port);
    assert.equal(upstream.count, 1);
    assert.equal(r.status, 429);
    assert.equal(r.headers['retry-after'], '7');
  });
}

test('429 server_is_overloaded is retried', async (t) => {
  const { port, upstream } = await setup(t, (req, res, n) => {
    if (n === 1) {
      res.writeHead(429, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ error: { code: 'server_is_overloaded' } }));
    }
    res.setHeader('content-type', 'text/event-stream');
    res.end(OK);
  });
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.ok(r.body.includes('response.completed'));
});

test('client closing during the pause stops further attempts', async (t) => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(OVERLOAD);
  }, ['--max', '50', '--hold', '60']);
  await request(port, { timeout: 1500 }).catch(() => {});
  await delay(300);
  const seen = upstream.count;
  await delay(5000);
  assert.ok(upstream.count <= seen + 1, `upstream kept being called: ${seen} -> ${upstream.count}`);
});

test('upstream break after commit breaks the client response instead of ending it', async (t) => {
  const { port } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created') + sse('response.output_text.delta', { delta: 'part' }));
    setTimeout(() => res.socket.destroy(), 200);
  });
  const r = await request(port);
  assert.equal(r.ended, false, 'truncated stream must not look like a clean end');
});

test('unknown events beyond the prelude limit are streamed instead of waiting for --hold', { timeout: 20000 }, async (t) => {
  const { port } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    for (let i = 0; i < 10; i++) res.write(sse('response.some_new_delta', { i }));
    setTimeout(() => res.end(sse('response.completed')), 6000);   // a long answer still in progress
  }, ['--prelude-events', '5', '--hold', '30']);
  const r = await request(port);
  assert.ok(r.firstByteMs !== null && r.firstByteMs < 3000, `first byte after ${r.firstByteMs} ms`);
  assert.ok(r.body.includes('response.some_new_delta'));
  assert.ok(r.body.includes('response.completed'));
});

test('on give-up the client gets the buffered service events plus a complete error frame', async (t) => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(sse('response.created', { response: { id: 'resp_x' } }) + sse('response.metadata') + OVERLOAD);
  }, ['--max', '2', '--hold', '30']);
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.ok(r.body.includes('response.created') && r.body.includes('response.metadata'));
  const errData = r.body.split('\n').filter((l) => l.startsWith('data:')).map((l) => JSON.parse(l.slice(5)));
  assert.equal(errData.at(-1).error.code, 'server_is_overloaded');
});

test('GET /models JSON is streamed through with the client Accept header', async (t) => {
  const big = JSON.stringify({ models: Array.from({ length: 2000 }, (_, i) => ({ slug: `m${i}`, note: 'line\n\nbreak is at capacity' })) });
  const { port, upstream } = await setup(t, (req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(big);
  });
  const r = await request(port, { method: 'GET', path: '/models?client_version=1', headers: { accept: 'application/json' } });
  assert.equal(upstream.count, 1);
  assert.equal(r.headers['content-type'], 'application/json');
  assert.equal(r.body, big);
  assert.equal(upstream.requests[0].headers.accept, 'application/json');
});

test('client aborting in the middle of the request body does not crash the relay', async (t) => {
  const { port, relay } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(OK);
  });
  const s = net.connect(port, '127.0.0.1');
  await once(s, 'connect');
  s.write('POST /responses HTTP/1.1\r\nHost: x\r\nContent-Length: 700000\r\n\r\n{"model":"x","input":"' + 'a'.repeat(100000));
  await delay(200);
  s.destroy();
  await delay(500);
  assert.equal(relay.exitCode, null, 'relay process exited');
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
});

test('WebSocket upgrade is refused with 501', { timeout: 5000 }, async (t) => {
  const { port } = await setup(t, () => {});
  const s = net.connect(port, '127.0.0.1');
  await once(s, 'connect');
  s.write('GET /responses HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
  const [data] = await once(s, 'data');
  s.destroy();
  assert.match(data.toString(), /^HTTP\/1\.1 501/);
});

for (const ct of [null, 'text/plain', 'application/octet-stream']) {
  test(`model call is parsed as SSE even with content-type ${ct}`, async (t) => {
    const { port, upstream } = await setup(t, (req, res, n) => {
      if (ct) res.setHeader('content-type', ct);
      res.end(sse('response.created') + sse('response.metadata') + (n === 1 ? OVERLOAD : OK));
    });
    const r = await request(port);
    assert.equal(upstream.count, 2);
    assert.ok(r.body.includes('response.completed'));
    assert.ok(!r.body.includes('server_is_overloaded'));
  });
}

// ---------------------------------------------------------------- v4: retry policy, idle timeout, CLI, pid file
for (const [status, expectedCalls] of [[500, 1], [501, 1], [502, 2], [503, 2], [504, 2]]) {
  test(`HTTP ${status} is ${expectedCalls === 1 ? 'passed to the client at once' : 'retried'}`, async (t) => {
    const { port, upstream } = await setup(t, (req, res, n) => {
      if (n === 1) {
        res.writeHead(status, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ error: { type: 'server_error', message: 'boom' } }));
      }
      res.setHeader('content-type', 'text/event-stream');
      res.end(OK);
    });
    const r = await request(port);
    assert.equal(upstream.count, expectedCalls);
    if (expectedCalls === 1) assert.equal(r.status, status);
    else assert.ok(r.body.includes('response.completed'));
  });
}

test('HTTP 500 with an overload code is retried', async (t) => {
  const { port, upstream } = await setup(t, (req, res, n) => {
    if (n === 1) {
      res.writeHead(500, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ error: { code: 'server_is_overloaded' } }));
    }
    res.setHeader('content-type', 'text/event-stream');
    res.end(OK);
  });
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.ok(r.body.includes('response.completed'));
});

test('stream that stalls after the first output is aborted by --idle, not left open', { timeout: 15000 }, async (t) => {
  const { port, upstream, log } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created') + sse('response.output_text.delta', { delta: 'part' }));
    // then silence, connection kept open
  }, ['--idle', '2', '--hold', '60']);
  const t0 = Date.now();
  const r = await request(port, { timeout: 12000 });
  const ms = Date.now() - t0;
  assert.equal(upstream.count, 1);
  assert.equal(r.ended, false, 'idle abort must look like a broken transfer');
  assert.ok(r.body.includes('part'));
  assert.ok(ms >= 1800 && ms < 6000, `aborted after ${ms} ms`);
  assert.match(log(), /no data for 2s after the first output/);
});

test('--idle does not cut a slow stream that keeps sending', { timeout: 15000 }, async (t) => {
  const { port } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created') + sse('response.output_text.delta', { delta: 'a' }));
    let i = 0;
    const iv = setInterval(() => {
      if (++i < 5) return res.write(sse('response.output_text.delta', { delta: String(i) }));
      clearInterval(iv);
      res.end(sse('response.completed'));
    }, 1000);                                       // 5 s in total, idle limit 2 s
  }, ['--idle', '2']);
  const r = await request(port);
  assert.equal(r.ended, true);
  assert.ok(r.body.includes('response.completed'));
});

for (const args of [['--hold', 'abc'], ['--rotate-every', '0'], ['--port', '70000'], ['--max', '-1'], ['--idle', '1.5'], ['--hodl', '5'], ['--up', 'not a url'], ['--hold']]) {
  test(`invalid arguments ${args.join(' ')} exit with code 2`, async () => {
    const work = await mkdtemp(join(tmpdir(), 'codex-relay-cli-'));
    try {
      const script = join(work, 'codex_retry_relay.mjs');
      await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
      await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
      await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
      const p = spawn(process.execPath, [script, ...args], { windowsHide: true });
      const [code] = await once(p, 'exit');
      assert.equal(code, 2);
    } finally {
      await rm(work, { recursive: true, force: true });
    }
  });
}

test('--help prints options and exits with code 0', async () => {
  const { spawnSync } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const r = spawnSync(process.execPath, [fileURLToPath(new URL('./codex_retry_relay.mjs', import.meta.url)), '--help'], { encoding: 'utf8' });
  assert.equal(r.status, 0);
  assert.match(r.stdout, /--prelude-idle SEC/);
});

test('relay.pid holds the relay pid while it runs', async (t) => {
  const { relay } = await setup(t, () => {});
  const { readFile } = await import('node:fs/promises');
  const script = relay.spawnargs[1];
  const pid = (await readFile(join(script, '..', 'relay.pid'), 'utf8')).trim();
  assert.equal(pid, String(relay.pid));
});

test('malformed saved config is ignored and the relay still starts', async () => {
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-config-'));
  try {
    const script = join(work, 'codex_retry_relay.mjs');
    await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
    await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
    await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
    await writeFile(join(work, 'relay.config.json'), '{malformed', 'utf8');
    const port = await freePort();
    const relay = spawn(process.execPath, [script, '--port', String(port)], { windowsHide: true });
    let out = '';
    relay.stdout.on('data', (c) => { out += c; });
    relay.stderr.on('data', (c) => { out += c; });
    for (let i = 0; i < 150 && !out.includes('relay listening') && relay.exitCode === null; i++) await delay(20);
    assert.equal(relay.exitCode, null, out);
    assert.match(out, /ignored unreadable relay\.config\.json/);
    assert.match(out, /relay listening/);
    relay.kill();
    await once(relay, 'exit');
  } finally {
    await rm(work, { recursive: true, force: true });
  }
});

// ---- v4.2: speed-oriented changes
const summaryOf = (out) => out.split('\n').filter((l) => l.includes('request_summary {'))
  .map((l) => JSON.parse(l.slice(l.indexOf('{')))).filter((s) => s.method === 'POST').at(-1);

test('queue_full and flex_unavailable are retried like an overload', async (t) => {
  const frame = (code) => 'event: error\n' + `data: ${JSON.stringify({ type: 'error', error: { type: 'server_error', code, message: 'busy' } })}\n\n`;
  const { port, upstream } = await setup(t, (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(n === 1 ? frame('queue_full') : n === 2 ? frame('flex_unavailable') : OK);
  });
  const r = await request(port);
  assert.equal(upstream.count, 3);
  assert.ok(r.body.includes('response.completed'));
});

test('a slow overload is retried at once, without the backoff pause on top', { timeout: 20000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n <= 3) { await delay(2100); res.end(OVERLOAD); } else res.end(OK);
  });
  const r = await request(port, { timeout: 20000 });
  assert.equal(upstream.count, 4);
  assert.ok(r.body.includes('response.completed'));
  await delay(100);
  const s = summaryOf(log());
  // old behaviour slept ~0.5 + 1 + 2 s between these attempts
  assert.ok(s.pause_ms < 1200, `pause_ms=${s.pause_ms}`);
  assert.ok(s.overload_ms >= 6000, `overload_ms=${s.overload_ms}`);
});

test('server retry-after inside the SSE error is recorded but not waited for', { timeout: 10000 }, async (t) => {
  const withRa = 'event: error\n' + `data: ${JSON.stringify({ type: 'error', error: { type: 'service_unavailable_error',
    code: 'server_is_overloaded', message: 'overloaded', headers: { 'retry-after': '356' } } })}\n\n`;
  const { port, log } = await setup(t, (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(n === 1 ? withRa : OK);
  });
  const t0 = Date.now();
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.ok(Date.now() - t0 < 5000);
  await delay(100);
  assert.equal(summaryOf(log()).retry_after_s, 356);
  assert.ok(log().includes('retry-after 356s, ignored'));
});

test('an unfinished huge service frame counts toward the prelude byte limit', { timeout: 15000 }, async (t) => {
  const { port } = await setup(t, async (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write('data: {"type":"response.mystery","pad":"' + 'x'.repeat(4000));   // never finished
    await delay(5000);
    res.end('"}\n\n' + OK);
  }, ['--prelude-bytes', '2048', '--hold', '60']);
  const r = await request(port, { timeout: 15000 });
  assert.ok(r.firstByteMs < 3000, `first byte after ${r.firstByteMs} ms`);
  assert.ok(r.body.includes('response.completed'));
});

test('request_summary has request size parts and commit reason, without content', async (t) => {
  const { port, log } = await setup(t, (req, res) => { res.setHeader('content-type', 'text/event-stream'); res.end(OK); });
  const body = JSON.stringify({ model: 'gpt-6.2-sol', instructions: 'SECRET-INSTR', input: [{ role: 'user', content: 'SECRET-INPUT' }], tools: [{ name: 'shell' }] });
  await request(port, { body });
  await delay(100);
  const s = summaryOf(log());
  assert.equal(s.req_bytes, Buffer.byteLength(body));
  assert.equal(s.response_bytes, Buffer.byteLength(OK));
  assert.equal(s.input_items, 1);
  assert.ok(s.input_bytes > 0 && s.tools_bytes > 0 && s.instructions_bytes === 'SECRET-INSTR'.length);
  assert.equal(s.commit_reason, 'response.output_item.added');
  assert.ok(!log().includes('SECRET'));
});

test('slow headers do not mask fast SSE overload, usage belongs to completed response', async t => {
  const tool = { type: 'additional_tools', tools: [{ name: 'SECRET' }] };
  const { port, log } = await setup(t, async (req, res, n) => {
    res.setHeader('x-codex-plan-type', 'SECRET');
    res.setHeader('cf-ray', 'SECRET-EWR');
    res.setHeader('x-codex-primary-used-percent', n === 1 ? '13' : '14');
    res.setHeader('x-codex-secondary-used-percent', n === 1 ? 'SECRET' : '0');
    if (n === 1) {
      await delay(2100);
      res.end(sse('response.created') + OVERLOAD);
    } else res.end(sse('response.completed', { response: { usage: {
      input_tokens: 1024, input_tokens_details: { cached_tokens: 896 },
      output_tokens: 8, output_tokens_details: { reasoning_tokens: 0 }, other: 'SECRET',
    } } }));
  });
  await request(port, { body: JSON.stringify({ model: 'test', input: [tool], prompt_cache_key: 'SECRET-key' }) });
  await delay(100);
  const s = summaryOf(log());
  assert.equal(s.tools_bytes, Buffer.byteLength(JSON.stringify(tool)));
  assert.equal(s.embedded_tools_bytes, s.tools_bytes);
  assert.deepEqual([s.input_tokens,s.cached_tokens,s.uncached_tokens,s.output_tokens,s.reasoning_tokens], [1024,896,128,8,0]);
  const [a,b] = log().split('\n').filter(l => l.includes('attempt_summary ')).map(l => JSON.parse(l.split('attempt_summary ')[1]));
  assert.ok(a.headers_ms >= 2000 && a.post_sse_ms < 2000 && a.fast_overload);
  assert.equal(a.socket_reused, false);
  assert.equal(a.edge, 'EWR');
  assert.equal(a.primary_used_pct, 13);
  assert.equal(a.secondary_used_pct, null);
  assert.equal(b.primary_used_pct, 14);
  assert.equal(b.secondary_used_pct, 0);
  assert.match(a.cache_group, /^[a-f0-9]{16}$/);
  assert.equal(a.cache_group, b.cache_group);
  assert.equal(b.previous_failure, 'fast_overload');
  assert.equal(b.fast_streak, 1);
  assert.ok(b.retry_gap_ms >= 1750);
  assert.equal(s.cached_pct, 87.5);
  assert.ok(!log().includes('SECRET'));
});

test('optional direct pool reuses a socket after 8 seconds without a timeout hint', async t => {
  if (!(await import('node:fs')).existsSync(new URL('./node_modules/undici/package.json', import.meta.url))) return t.skip('standalone');
  const sockets = [];
  const {port,log} = await setup(t,(req,res)=>{
    sockets.push(req.socket);
    req.socket.server.keepAliveTimeout = 16000;
    res.setHeader('Connection','keep-alive');
    res.end(OK);
  });
  assert.equal((await request(port)).body,OK);
  await delay(8200);
  assert.equal((await request(port)).body,OK);
  assert.equal(sockets[0],sockets[1]);
  await delay(80);
  const rows=log().split('\n').filter(l=>l.includes('attempt_summary ')).map(l=>JSON.parse(l.split('attempt_summary ')[1]));
  assert.ok(rows[1].socket_reused && rows[1].socket_age_ms>=8000);
});

test('delayed EOF after overload permits reuse without leaking the tail', async t => {
  const sockets = [];
  const { port, log } = await setup(t, async (req,res,n) => {
    sockets.push(req.socket);
    if (n === 1) { res.write(OVERLOAD); await delay(50); res.end('ignored'); }
    else res.end(OK);
  });
  const body = JSON.stringify({model:'test',prompt_cache_key:'private',input:'x'});
  assert.equal((await request(port,{body})).body,OK);
  assert.equal(sockets[0],sockets[1]);
  await request(port,{body:body+'  '});
  await delay(100);
  const s = log().split('\n').filter(l=>l.includes('request_summary ')).map(l=>JSON.parse(l.split('request_summary ')[1])).at(-1);
  assert.equal(s.bytes_delta,2);
  assert.ok(s.closed_ms >= s.received_ms);
  assert.ok(Number.isFinite(s.since_success_ms));
});

test('closing after completion preserves a reusable socket and one completed summary', async t => {
  const sockets = [];
  const {port,log} = await setup(t, async (req,res,n) => {
    sockets.push(req.socket);
    res.write(OK);
    if (n===1) await delay(120);
    res.end();
  });
  await new Promise((resolve,reject)=>{
    const req=http.request({host:'127.0.0.1',port,path:'/responses',method:'POST'},res=>{
      res.once('data',()=>{res.destroy();resolve();});
    });
    req.on('error',reject);
    req.end('{"model":"test"}');
  });
  await delay(250);
  const s=summaryOf(log());
  assert.equal(s.outcome,'completed');
  assert.equal(s.client_closed_after_completed,true);
  assert.equal((await request(port)).body,OK);
  assert.equal(sockets[0],sockets[1]);
  assert.ok(!log().includes('client gone'));
});

test('a stalled error tail is aborted promptly', async t => {
  let closed = false;
  const {port} = await setup(t, (_,res,n) => {
    if (n===1) {res.on('close',()=>{closed=true;});res.write(OVERLOAD);}
    else res.end(OK);
  });
  assert.equal((await request(port)).body,OK);
  assert.ok(closed);
});

test('--prelude-bytes above 1 MiB is rejected', async () => {
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-arg-'));
  const script = join(work, 'codex_retry_relay.mjs');
  await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
  await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
  await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
  const p = spawn(process.execPath, [script, '--port', String(await freePort()), '--prelude-bytes', String(2 * 1024 * 1024)]);
  const [code] = await once(p, 'exit');
  await rm(work, { recursive: true, force: true });
  assert.equal(code, 2);
});

// ---- v4.3: parallel attempts
test('--parallel 2: the faster attempt wins and the slower one is cancelled', { timeout: 15000 }, async (t) => {
  const closed = [];
  const { port, upstream } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created', { response: { id: `resp_${n}` } }));
    res.on('close', () => closed.push(n));
    if (n === 1) { await delay(3000); if (!res.destroyed) res.end(OVERLOAD); }
    else { await delay(300); res.end(OK); }
  }, ['--parallel', '2']);
  const r = await request(port);
  assert.ok(r.firstByteMs < 1500, `first byte after ${r.firstByteMs} ms`);
  assert.ok(r.body.includes('response.completed'));
  assert.equal(r.body.split('response.completed').length - 1, 1);
  assert.equal(upstream.count, 2);
  await delay(300);
  assert.ok(closed.includes(1), 'losing attempt was not aborted');
});

test('--parallel 2: both answer, the client gets exactly one stream', { timeout: 10000 }, async (t) => {
  const { port } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    await delay(n === 1 ? 200 : 400);
    res.write(sse('response.output_item.added'));
    await delay(100);
    res.end(sse('response.output_text.delta', { delta: `from-${n}` }) + sse('response.completed', { response: { id: `resp_${n}` } }));
  }, ['--parallel', '2']);
  const r = await request(port);
  assert.ok(r.body.includes('from-1'));
  assert.ok(!r.body.includes('from-2'));
});

test('--parallel 2: a rate limit on one attempt does not hide the answer of the other', { timeout: 10000 }, async (t) => {
  const { port } = await setup(t, async (req, res, n) => {
    if (n === 1) {
      res.statusCode = 429; res.setHeader('retry-after', '3'); res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ error: { code: 'route_rate_limit_exceeded', message: 'Rate limit exceeded' } }));
      return;
    }
    res.setHeader('content-type', 'text/event-stream');
    await delay(500);
    res.end(OK);
  }, ['--parallel', '2']);
  const r = await request(port);
  assert.equal(r.status, 200);
  assert.ok(r.body.includes('response.completed'));
});

test('--parallel 2: a rate limit reaches the client when no attempt can answer', { timeout: 10000 }, async (t) => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.statusCode = 429; res.setHeader('retry-after', '3'); res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ error: { code: 'route_rate_limit_exceeded', message: 'Rate limit exceeded' } }));
  }, ['--parallel', '2', '--max', '1']);
  const r = await request(port);
  assert.equal(r.status, 429);
  assert.ok(Number(r.headers['retry-after']) >= 3);
  assert.equal(upstream.count, 2);
});

test('--parallel 2: all overloaded -> give-up after 2×--max attempts and returns the overload frame', { timeout: 15000 }, async (t) => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(OVERLOAD);
  }, ['--parallel', '2', '--max', '3']);
  const r = await request(port);
  assert.equal(upstream.count, 6);
  assert.ok(r.body.includes('server_is_overloaded'));
});

test('--hedge-delay: no second attempt when the first answers before the delay', { timeout: 10000 }, async (t) => {
  const { port, upstream } = await setup(t, async (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    await delay(200);
    res.end(OK);
  }, ['--parallel', '2', '--hedge-delay', '1500']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  await delay(1800);
  assert.equal(upstream.count, 1);
});

test('--parallel 2: client leaving cancels every attempt in flight', { timeout: 10000 }, async (t) => {
  const closed = [];
  const { port, upstream } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    res.on('close', () => closed.push(n));
    await delay(5000);
    if (!res.destroyed) res.end(OK);
  }, ['--parallel', '2']);
  const req = http.request({ host: '127.0.0.1', port, method: 'POST', path: '/responses' });
  req.on('error', () => {});
  req.end('{"model":"gpt-6.2-sol"}');
  await delay(800);
  req.destroy();
  await delay(500);
  assert.equal(upstream.count, 2);
  assert.deepEqual(closed.sort(), [1, 2]);
});

test('GET /models is never sent in parallel', async (t) => {
  const { port, upstream } = await setup(t, (req, res) => { res.setHeader('content-type', 'application/json'); res.end('{"models":[]}'); }, ['--parallel', '3']);
  await request(port, { method: 'GET', path: '/models' });
  assert.equal(upstream.count, 1);
});

test('--parallel 2: summary counts real refusals, not cancelled parallel attempts', { timeout: 10000 }, async (t) => {
  const { port, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    if (n === 1) { await delay(200); res.end(OK); return; }        // first attempt answers, second is cancelled
    await delay(2000); if (!res.destroyed) res.end(OK);
  }, ['--parallel', '2']);
  await request(port);
  await delay(150);
  let s = summaryOf(log());
  assert.equal(s.parallel, 2);
  assert.equal(s.attempts, 2);
  assert.equal(s.refused, 0);
  assert.equal(s.won_attempt, 1);
});

test('--parallel 2: an overloaded attempt is counted as refused', { timeout: 10000 }, async (t) => {
  const { port, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    if (n === 1) { res.end(OVERLOAD); return; }
    await delay(300); res.end(OK);
  }, ['--parallel', '2']);
  await request(port);
  await delay(150);
  const s = summaryOf(log());
  assert.equal(s.refused, 1);
  assert.notEqual(s.won_attempt, 1);
});

test('relay_status: parallel calls without refusals count as first-try', async () => {
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-status-'));
  const logFile = join(work, 'relay.log');
  const p = (n) => String(n).padStart(2, '0');
  const d = new Date(Date.now() - 60e3);
  const off = -d.getTimezoneOffset();
  const ts = `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}${off >= 0 ? '+' : '-'}${p(Math.floor(Math.abs(off) / 60))}:${p(Math.abs(off) % 60)}`;
  const line = (o) => `${ts} request_summary ${JSON.stringify({ method: 'POST', path: '/responses', response_completed: true, outcome: 'completed', first_event_ms: 9000, ...o })}`;
  const { writeFile } = await import('node:fs/promises');
  await writeFile(logFile, [line({ attempts: 2, parallel: 2, refused: 0 }), line({ attempts: 2, parallel: 2, refused: 0 }),
    line({ attempts: 1, refused: 0, response_completed: false, outcome: 'client_gone_before_completed' }),
    line({ attempts: 1, refused: 0, response_completed: false, outcome: 'completed' }),
    line({ attempts: 1, refused: 0, response_completed: false, outcome: 'upstream_idle' }),
    line({ attempts: 3, parallel: 2, refused: 1 })].join('\n') + '\n');
  const { execFileSync } = await import('node:child_process');
  let out = '';
  try { out = execFileSync(process.execPath, [new URL('./relay_status.mjs', import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1'), '--log', logFile, '--hours', '1'], { encoding: 'utf8' }); }
  catch (e) { out = e.stdout; }
  await rm(work, { recursive: true, force: true });
  assert.match(out, /прошли с первой попытки:\s+2 /);
  assert.match(out, /понадобился повтор:\s+1,/);
  assert.match(out, /оборванных параллельных 3/);
  assert.match(out, /завершились ошибкой:\s+2/);
  assert.match(out, /клиент отключился до завершения:\s+1/);
});

test('--proxy routes upstream traffic with Proxy-Authorization, retries overload, and redacts password in log', async (t) => {
  const seenProxyAuth = [];
  const seenProxyUrls = [];
  const proxy = http.createServer((clientReq, clientRes) => {
    seenProxyAuth.push(clientReq.headers['proxy-authorization'] || '');
    seenProxyUrls.push(clientReq.url);
    const target = new URL(clientReq.url);
    const headers = { ...clientReq.headers };
    delete headers['proxy-authorization'];
    const up = http.request({ host: target.hostname, port: target.port, method: clientReq.method, path: target.pathname + target.search, headers }, (upRes) => {
      clientRes.writeHead(upRes.statusCode, upRes.headers);
      upRes.pipe(clientRes);
    });
    up.on('error', (e) => { clientRes.statusCode = 502; clientRes.end(e.message); });
    clientReq.pipe(up);
  });
  const proxyPort = await listen(proxy);
  t.after(async () => {
    proxy.closeAllConnections();
    await new Promise((r) => proxy.close(r));
  });

  const { port, upstream, log } = await setup(t, (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.end(n === 1 ? OVERLOAD : OK);
  }, ['--proxy', `http://alice:s3cr3t@127.0.0.1:${proxyPort}`]);

  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.equal(r.status, 200);
  assert.ok(r.body.includes('response.completed'));
  assert.equal(seenProxyUrls.length, 2);
  assert.ok(seenProxyUrls.every((u) => u.startsWith('http://127.0.0.1:') && u.endsWith('/responses')));
  const expectedAuth = 'Basic ' + Buffer.from('alice:s3cr3t').toString('base64');
  assert.deepEqual(seenProxyAuth, [expectedAuth, expectedAuth]);
  assert.ok(log().includes(`proxy=http://***@127.0.0.1:${proxyPort}`), log());
  assert.ok(!log().includes('s3cr3t'), 'proxy password must not appear in relay log');
});

test('--proxy: upstream break after commit breaks the client response instead of ending it', async (t) => {
  const proxy = http.createServer((clientReq, clientRes) => {
    const target = new URL(clientReq.url);
    const up = http.request({ host: target.hostname, port: target.port, method: clientReq.method, path: target.pathname + target.search, headers: clientReq.headers }, (upRes) => {
      clientRes.writeHead(upRes.statusCode, upRes.headers);
      upRes.on('error', () => clientRes.destroy());
      upRes.on('close', () => { if (!upRes.complete) clientRes.destroy(); });
      upRes.pipe(clientRes);
    });
    up.on('error', () => clientRes.destroy());
    clientReq.pipe(up);
  });
  const proxyPort = await listen(proxy);
  t.after(async () => {
    proxy.closeAllConnections();
    await new Promise((r) => proxy.close(r));
  });

  const { port } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created') + sse('response.output_text.delta', { delta: 'part' }));
    setTimeout(() => res.socket.destroy(), 200);
  }, ['--proxy', `http://127.0.0.1:${proxyPort}`]);

  const r = await request(port);
  assert.equal(r.ended, false, 'truncated proxied stream must not look like a clean end');
});

test('--proxy uses HTTP CONNECT tunnel for https:// upstreams and never falls back to direct', async (t) => {
  const connects = [];
  const proxy = http.createServer();
  proxy.on('connect', (req, clientSocket) => {
    connects.push({ url: req.url, auth: req.headers['proxy-authorization'] || '' });
    clientSocket.end('HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n');
  });
  const proxyPort = await listen(proxy);
  t.after(async () => {
    proxy.closeAllConnections();
    await new Promise((r) => proxy.close(r));
  });

  const work = await mkdtemp(join(tmpdir(), 'codex-relay-connect-'));
  const script = join(work, 'codex_retry_relay.mjs');
  await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
  await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
  await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
  const port = await freePort();
  const relay = spawn(process.execPath, [script, '--port', String(port), '--up', 'https://example.invalid:8443/backend',
    '--proxy', `http://bob:pw99@127.0.0.1:${proxyPort}`, '--max', '5', '--hold', '5'], { windowsHide: true });
  let out = '';
  relay.stdout.on('data', (c) => { out += c; });
  relay.stderr.on('data', (c) => { out += c; });
  const exited = once(relay, 'exit');
  for (let i = 0; i < 100 && !out.includes('relay listening') && relay.exitCode === null; i++) await delay(20);
  t.after(async () => {
    if (relay.exitCode === null) { relay.kill(); await exited; }
    await rm(work, { recursive: true, force: true });
  });

  const r = await request(port, { method: 'GET', path: '/models' });
  assert.equal(r.status, 503);
  assert.equal(connects.length, 1);
  assert.equal(connects[0].url, 'example.invalid:8443');
  assert.equal(connects[0].auth, 'Basic ' + Buffer.from('bob:pw99').toString('base64'));
  assert.match(out, /proxy CONNECT 407/);
  for (let i = 0; i < 3; i++) {
    const error = await request(port);
    assert.equal(error.status, 503);
    assert.match(error.body, /proxy_connect_407/);
    if (i === 2) assert.ok(Number(error.headers['retry-after']) > 0);
  }
  assert.equal(connects.length, 3);
});

for (const bad of [['--proxy'], ['--proxy', 'socks5://127.0.0.1:1080']]) {
  test(`invalid proxy arguments ${bad.join(' ')} exit with code 2`, async (t) => {
    const work = await mkdtemp(join(tmpdir(), 'codex-relay-badproxy-'));
    const script = join(work, 'codex_retry_relay.mjs');
    await copyFile(new URL('./relay_policy.mjs', import.meta.url), join(work, 'relay_policy.mjs'));
    await copyFile(new URL('./relay_ui.mjs', import.meta.url), join(work, 'relay_ui.mjs'));
    await copyFile(new URL('./codex_retry_relay.mjs', import.meta.url), script);
    t.after(() => rm(work, { recursive: true, force: true }));
    const child = spawn(process.execPath, [script, ...bad], { windowsHide: true });
    let out = '';
    child.stdout.on('data', (c) => { out += c; });
    child.stderr.on('data', (c) => { out += c; });
    const [code] = await once(child, 'exit');
    assert.equal(code, 2, out);
    assert.match(out, /invalid arguments/);
  });
}

for (const [body, outcome] of [['', 'upstream_empty'], [sse('response.created'), 'upstream_incomplete'],
  [sse('response.output_text.delta', { delta: 'partial' }), 'upstream_incomplete']]) {
  test('clean EOF without completion: ' + (body || 'empty'), async (t) => {
    const { port, log, upstream } = await setup(t, (_, res) => res.end(body));
    assert.equal((await request(port)).body, body);
    await delay(100);
    assert.equal(summaryOf(log()).outcome, outcome);
    assert.equal(upstream.count, 1);
  });
}

for (const path of ['/responses', '/models']) {
  test('disconnect immediately aborts a silent upstream after first bytes: ' + path, { timeout: 6000 }, async (t) => {
    let closed = false;
    const { port } = await setup(t, (_, res) => {
      res.on('close', () => { closed = true; });
      res.write(path === '/models' ? '[' : sse('response.output_item.added'));
    }, ['--idle', '0']);
    const q = http.request({ host: '127.0.0.1', port, path, method: path === '/models' ? 'GET' : 'POST' });
    q.end();
    const [r] = await once(q, 'response');
    await once(r, 'data');
    r.destroy();
    for (let i = 0; i < 60 && !closed; i++) await delay(25);
    assert.ok(closed);
  });
}

test('unrelated POST is never replayed, including a similar suffix', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => {
    res.writeHead(503);
    res.end('busy');
  }, ['--parallel', '3']);
  for (const path of ['/other', '/other/responses']) assert.equal((await request(port, { path })).status, 503);
  assert.equal(upstream.count, 2);
});

test('respect retry-after waits on HTTP and preserves SSE if it exceeds hold', async (t) => {
  const busy = sse('error', { error: { code: 'server_is_overloaded', headers: { 'retry-after': '360' } } });
  const { port, upstream, log } = await setup(t, (_, res, n) => {
    if (n === 1) { res.writeHead(503, { 'retry-after-ms': '950' }); return res.end('busy'); }
    res.end(busy);
  }, ['--respect-retry-after', '--hold', '5']);
  const r = await request(port);
  assert.ok(r.firstByteMs >= 940);
  assert.equal(r.body, busy);
  assert.equal(upstream.count, 2);
  assert.match(log(), /retry-after exceeds hold/);
});

test('retry budget is shared but first requests are free', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => res.end(OVERLOAD), ['--retry-burst', '1', '--parallel', '3', '--max', '1', '--hold', '1']);
  await Promise.all([request(port), request(port)]);
  assert.equal(upstream.count, 3);
});

test('reject oversized uploads with length and chunked framing', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => res.end(OK), ['--body-limit', '1024']);
  for (const headers of [{ 'content-length': '2048' }, { 'transfer-encoding': 'chunked' }])
    assert.equal((await request(port, { headers, body: 'x'.repeat(2048) })).status, 413);
  assert.equal((await request(port)).status, 200);
  assert.equal(upstream.count, 1);
});

test('skip large telemetry event, preserve bytes and resume after split separator', async (t) => {
  const opening = sse('response.output_item.added') + 'data: ' + 'x'.repeat(5000) + '\r\n\r';
  const { port, log } = await setup(t, async (_, res) => {
    res.write(opening);
    await delay(60);
    res.end('\n' + OK);
  }, ['--frame-limit', '1024']);
  assert.equal((await request(port)).body, opening + '\n' + OK);
  await delay(100);
  const s = summaryOf(log());
  assert.equal(s.skipped_frames, 1);
  assert.equal(s.response_completed, true);
  assert.ok(s.total_ms >= s.first_text_ms && s.first_text_ms >= s.first_sse_ms);
  assert.ok(log().includes('[' + s.request_id.slice(0, 8) + '] attempt_summary '));
});

test('passive observations distinguish dispatch order, retries and concurrent calls', { timeout: 10000 }, async (t) => {
  const { port, log, upstream } = await setup(t, async (_, res, n) => {
    if (n === 1) { await delay(200); return res.end(OVERLOAD); }
    res.end(OK);
  });
  const first = request(port, { body: '{"model":"test","input":"DO_NOT_LOG"}' });
  for (let i = 0; i < 200 && !upstream.count; i++) await delay(5);
  assert.equal(upstream.count, 1);
  await Promise.all([first, request(port)]);
  await request(port);
  await delay(100);
  const rows = log().split('\n').filter(l => l.includes('attempt_summary ')).map(l => JSON.parse(l.split('attempt_summary ')[1]));
  assert.equal(upstream.count, 4);
  assert.deepEqual(rows.map(r => r.seq), [2, 1, 3, 4]);
  assert.equal(rows[0].pending, 1);
  assert.equal(rows[1].result, 'overload');
  assert.equal(rows[2].attempt, 2);
  assert.equal(rows[2].request_id, rows[1].request_id);
  assert.equal(rows[2].previous_seq, 1);
  assert.equal(rows[3].previous_seq, 3);
  assert.ok(rows[3].decision_gap_ms >= 0);
  assert.ok(!log().includes('DO_NOT_LOG'));
});

test('respect retry-after preserves last gateway status and headers beyond deadline', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => {
    res.writeHead(503, { 'retry-after': '90', 'x-request-id': 'busy-test' });
    res.end('busy');
  }, ['--respect-retry-after', '--hold', '2']);
  const r = await request(port);
  assert.equal(r.status, 503);
  assert.equal(r.headers['retry-after'], '90');
  assert.equal(r.headers['x-request-id'], 'busy-test');
  assert.equal(r.body, 'busy');
  assert.equal(upstream.count, 1);
});

test('large stream survives repeated drain waits without corrupting events', async (t) => {
  const body = sse('response.output_item.added') +
    sse('response.output_text.delta', { delta: 'ф'.repeat(90000) }).repeat(24) + OK;
  const { port, log } = await setup(t, (_, res) => res.end(body));
  const r = await request(port);
  assert.ok(r.body === body);
  await delay(100);
  assert.equal(summaryOf(log()).response_completed, true);
  assert.doesNotMatch(log(), /MaxListenersExceededWarning/);
});

test('pattern report excludes concurrent calls, retries, and other relay runs from previous-call comparison', async (t) => {
  const { writeFile } = await import('node:fs/promises');
  const { spawnSync } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-pattern-'));
  t.after(() => rm(work, { recursive: true, force: true }));
  const file = join(work, 'relay.log');
  const ts = new Date().toISOString().slice(0, 19).replace('T', ' ') + '+00:00';
  const row = (seq, result, extra = {}) => ts + ' [aabbccdd] attempt_summary ' + JSON.stringify({
    run: 'a', seq, request_id: String(seq), started: Date.now(), attempt: 1, pending: 0,
    model: 'test', bytes: 123, previous_seq: seq - 1, decision_gap_ms: 500, result, ...extra,
  });
  const start = Date.now() - 5000;
  const group = { cache_group: 'abc', elapsed_ms: 500, socket_reused: true, plan: 'plus' };
  const summary = ts + ' request_summary ' + JSON.stringify({ request_id:'2', path:'/responses', method:'POST',
    attempts:1, response_completed:true, outcome:'completed', uncached_tokens:192 });
  await writeFile(file, [row(1, 'overload', { ...group, started: start }), row(2, 'output', { ...group, started: start+1000 }), summary, row(3, 'overload', { pending: 1 }),
    row(4, 'output', { attempt: 2 }), row(5, 'overload', { run: 'b' })].join('\n'));
  const r = spawnSync(process.execPath, [fileURLToPath(new URL('./relay_status.mjs', import.meta.url)), '--log', file], { encoding: 'utf8' });
  assert.match(r.stdout, /После отказа другого запроса — 0\/1/);
  assert.doesNotMatch(r.stdout, /После начала другого ответа/);
  assert.match(r.stdout, /Первая попытка — 3\/4/);
  assert.match(r.stdout, /Тот же ключ кэша за 60 с, первые попытки после перегрузки — перегрузок 0\/1/);
  assert.match(r.stdout, /plus \/ test .*вне кэша 192/);
});

const routeError = JSON.stringify({ error: { code: 'route_rate_limit_exceeded', message: 'Rate limit exceeded' } });
function route429(res, headers) {
  res.writeHead(429, { 'content-type': 'application/json', ...headers });
  res.end(routeError);
}

async function waitForCooldown(log) {
  for (let i = 0; i < 100 && !log().includes('route cooldown'); i++) await delay(15);
  assert.match(log(), /route cooldown/);
}

test('route 429 waits, gates new model calls, leaves GET free and staggers resumption', async (t) => {
  const times = [];
  const { port, log, upstream } = await setup(t, (req, res) => {
    if (req.method === 'GET') return res.end('models');
    times.push(Date.now());
    if (times.length === 1) return route429(res, { 'retry-after': '1' });
    res.end(OK);
  }, ['--max', '2', '--hold', '5']);
  const first = request(port);
  await waitForCooldown(log);
  const next = request(port, { path: '/responses?test=1' });
  assert.equal((await request(port, { method: 'GET', path: '/models' })).body, 'models');
  assert.equal(times.length, 1);
  for (const r of await Promise.all([first, next])) assert.equal(r.body, OK);
  assert.equal(upstream.count, 4);
  assert.ok(times[1] - times[0] >= 990);
  assert.ok(times[2] - times[1] >= 110);
  await delay(100);
  const rows = log().split('\n').filter(l => l.includes('request_summary {'))
    .map(l => JSON.parse(l.slice(l.indexOf('{')))).filter(s => s.method === 'POST');
  assert.equal(rows.length, 2);
  assert.ok(rows.every(s => s.route_wait_ms >= 700 && s.response_completed));
  assert.equal(rows.find(s => s.route_limits === 1).retries, 1);
  assert.equal(rows.find(s => !s.route_limits).attempts, 1);
});

test('route 429 repeated until max returns original status, body and header', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => route429(res, { 'retry-after-ms': '150' }), ['--max', '2']);
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.equal(r.status, 429);
  assert.equal(r.body, routeError);
  assert.ok(Number(r.headers['retry-after-ms']) >= 150);
  assert.ok(r.firstByteMs >= 140);
});

test('route 429 beyond hold returns immediately and protects subsequent calls', async (t) => {
  const { port, upstream } = await setup(t, (_, res) => route429(res, { 'retry-after': '300' }), ['--hold', '4']);
  for (let i = 0; i < 2; i++) {
    const r = await request(port);
    assert.equal(r.status, 429);
    assert.equal(JSON.parse(r.body).error.code, 'route_rate_limit_exceeded');
    assert.ok(Number(r.headers['retry-after']) >= 295);
    assert.ok(r.firstByteMs < 2000);
  }
  assert.equal(upstream.count, 1);
});

test('route 429 without a valid hint or on another path passes through', async (t) => {
  const { port, upstream } = await setup(t, (_, res, n) => route429(res, [
    {}, { 'retry-after': 'bad' }, { 'retry-after': '-1' }, { 'retry-after': '5' },
  ][n - 1]));
  for (const path of ['/responses', '/responses', '/responses', '/models']) {
    const r = await request(port, { path, method: path === '/models' ? 'GET' : 'POST' });
    assert.equal(r.status, 429);
  }
  assert.equal(upstream.count, 4);
});

test('route 429 cancellation stops waiting without retrying', async (t) => {
  const { port, upstream, log } = await setup(t, (_, res) => route429(res, { 'retry-after-ms': '350' }));
  const q = http.request({ host: '127.0.0.1', port, path: '/responses', method: 'POST' });
  q.on('error', () => {});
  q.end('{}');
  await waitForCooldown(log);
  q.destroy();
  await delay(550);
  assert.equal(upstream.count, 1);
  assert.equal(summaryOf(log()).outcome, 'client_gone_before_completed');
});

test('route 429 later response extends the pause for all pending attempts', async (t) => {
  const times = [];
  const { port } = await setup(t, async (_, res, n) => {
    if (n === 2) await delay(80);
    times.push(Date.now());
    if (n <= 2) return route429(res, { 'retry-after-ms': n === 1 ? '300' : '650' });
    res.end(OK);
  });
  const both = await Promise.all([request(port), request(port)]);
  assert.ok(both.every(r => r.body === OK));
  assert.ok(times[2] - times[1] >= 640);
});

test('local health does not contact the upstream', async t => {
  const { port, upstream, relay } = await setup(t, (_, res) => res.end('unexpected'));
  const r = await request(port, { method: 'GET', path: '/_relay/health' });
  assert.equal(r.status, 200);
  assert.deepEqual(JSON.parse(r.body), { service: 'codex-retry-relay', pid: relay.pid, ok: true });
  assert.equal(upstream.count, 0);
});

test('web UI, stats JSON, and real-time SSE stream work without contacting upstream', async t => {
  const { port, upstream } = await setup(t, async (_, res, n) => {
    res.setHeader('Content-Type', 'text/event-stream');
    if (n === 1) return res.end(OVERLOAD);
    res.end(OK);
  });

  // Dashboard HTML on / and /_relay/
  for (const uiPath of ['/', '/_relay', '/_relay/']) {
    const html = await request(port, { method: 'GET', path: uiPath });
    assert.equal(html.status, 200);
    assert.match(html.headers['content-type'], /text\/html/);
    assert.match(html.body, /Codex Retry Relay/);
  }
  assert.equal(upstream.count, 0);

  // Open real-time SSE connection and wait for initial snapshot + post-request update
  const sseEvents = [];
  const sseReq = http.get({ host: '127.0.0.1', port, path: '/_relay/events?window=15m' });
  t.after(() => sseReq.destroy());
  const sseRes = await new Promise((resolve, reject) => {
    sseReq.once('response', resolve);
    sseReq.once('error', reject);
  });
  assert.equal(sseRes.statusCode, 200);
  assert.match(sseRes.headers['content-type'], /text\/event-stream/);
  let buf = '';
  const gotSaved = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('SSE update timeout')), 4000);
    sseRes.on('data', (chunk) => {
      buf += chunk.toString('utf8');
      let idx;
      while ((idx = buf.indexOf('\n\n')) !== -1) {
        const frame = buf.slice(0, idx);
        buf = buf.slice(idx + 2);
        const evLine = frame.split('\n').find((l) => l.startsWith('event: '));
        const dataLine = frame.split('\n').find((l) => l.startsWith('data: '));
        if (evLine === 'event: snapshot' && dataLine) {
          const snap = JSON.parse(dataLine.slice(6));
          sseEvents.push(snap);
          if (snap.kpi.completed === 1 && snap.kpi.saved === 1) {
            clearTimeout(timer);
            resolve(snap);
          }
        }
      }
    });
  });

  // Trigger an overloaded + recovered model call
  const r = await request(port);
  assert.equal(r.status, 200);
  assert.equal(r.body, OK);
  const liveSnap = await gotSaved;
  assert.equal(liveSnap.kpi.modelCalls, 1);
  assert.equal(liveSnap.kpi.overloadCount, 1);
  assert.equal(liveSnap.kpi.saved, 1);
  assert.ok(sseEvents.length >= 2);
  sseReq.destroy();

  // Verify /_relay/stats reflects the same telemetry
  const st = await request(port, { method: 'GET', path: '/_relay/stats?window=1h' });
  assert.equal(st.status, 200);
  const json = JSON.parse(st.body);
  assert.equal(json.kpi.completed, 1);
  assert.equal(json.kpi.saved, 1);
  assert.equal(json.recentRequests[0].model, 'gpt-6.2-sol');
});

test('dashboard tracks sends even with RPM limiting disabled', async t => {
  const { port } = await setup(t, (_, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.end(OK);
  }, ['--max-rpm', '0']);
  await request(port);
  const { runtime } = JSON.parse((await request(port, { method: 'GET', path: '/_relay/stats' })).body);
  assert.equal(runtime.rpmMax, 0);
  assert.equal(runtime.rpmUsed, 1);
});

test('web UI config API validates, guards CSRF, persists, masks proxy password, resets, and restarts', async t => {
  const { port, relay, log } = await setup(t, (_, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.end(OK);
  });

  // CSRF check: missing X-Relay-UI header or foreign origin must be rejected
  const noHdr = await request(port, { method: 'POST', path: '/_relay/config', body: JSON.stringify({ maxRpm: 12 }) });
  assert.equal(noHdr.status, 403);
  const badOrigin = await request(port, {
    method: 'POST', path: '/_relay/config',
    headers: { 'content-type': 'application/json', 'x-relay-ui': '1', origin: 'https://evil.example' },
    body: JSON.stringify({ maxRpm: 12 }),
  });
  assert.equal(badOrigin.status, 403);

  const uiHeaders = { 'content-type': 'application/json', 'x-relay-ui': '1', origin: `http://127.0.0.1:${port}` };

  // Validation error leaves config unchanged
  const bad = await request(port, {
    method: 'POST', path: '/_relay/config', headers: uiHeaders,
    body: JSON.stringify({ parallel: 9, proxy: 'socks5://127.0.0.1:1080' }),
  });
  assert.equal(bad.status, 400);
  assert.equal(JSON.parse(bad.body).ok, false);

  // Valid live update persists to relay.config.json and masks credentials
  const ok = await request(port, {
    method: 'POST', path: '/_relay/config', headers: uiHeaders,
    body: JSON.stringify({ parallel: 2, maxRpm: 15, gzipPost: true, proxy: 'http://alice:s3cr3t@127.0.0.1:8080' }),
  });
  assert.equal(ok.status, 200);
  const updated = JSON.parse(ok.body);
  assert.equal(updated.ok, true);
  assert.equal(updated.config.parallel, 2);
  assert.equal(updated.config.maxRpm, 15);
  assert.equal(updated.config.gzipPost, true);
  assert.equal(updated.config.proxy, 'http://***@127.0.0.1:8080');
  assert.equal(updated.config.hasProxyAuth, true);
  assert.equal(updated.config.hasSavedConfig, true);
  assert.doesNotMatch(ok.body, /s3cr3t/);
  assert.doesNotMatch(log(), /s3cr3t/);

  // __KEEP__ preserves existing proxy while updating another setting
  const keep = await request(port, {
    method: 'POST', path: '/_relay/config', headers: uiHeaders,
    body: JSON.stringify({ parallel: 1, proxy: '__KEEP__' }),
  });
  assert.equal(keep.status, 200);
  assert.equal(JSON.parse(keep.body).config.parallel, 1);
  assert.equal(JSON.parse(keep.body).config.proxy, 'http://***@127.0.0.1:8080');

  // Reset restores CLI defaults and removes relay.config.json
  const reset = await request(port, { method: 'POST', path: '/_relay/config/reset', headers: uiHeaders, body: '{}' });
  assert.equal(reset.status, 200);
  const rc = JSON.parse(reset.body).config;
  assert.equal(rc.maxRpm, 19);
  assert.equal(rc.gzipPost, false);
  assert.equal(rc.proxy, null);
  assert.equal(rc.hasSavedConfig, false);

  // Restart returns 202 and exits with code 1 (so supervisor respawns it)
  const exited = once(relay, 'exit');
  const rst = await request(port, { method: 'POST', path: '/_relay/restart', headers: uiHeaders, body: '{}' });
  assert.equal(rst.status, 202);
  assert.equal(JSON.parse(rst.body).restarting, true);
  const [exitCode] = await exited;
  assert.equal(exitCode, 1);
});

test('models are coalesced and cached per account, credentials, version and representation', async t => {
  const { port, upstream } = await setup(t, async (_, res, n) => {
    await delay(60);
    res.setHeader('Content-Type', 'application/json');
    res.setHeader('X-Request-Id', 'req' + n);
    res.end(JSON.stringify({ n }));
  });
  const get = (account = 'a', token = 'alpha', version = '1', accept = 'application/json') =>
    request(port, { method: 'GET', path: '/models?client_version=' + version, headers: {
      'chatgpt-account-id': account, authorization: 'Bearer ' + token, accept,
    } });
  const results = await Promise.all([get(),get(),get()]);
  assert.deepEqual(results.map(r => r.body), ['{"n":1}', '{"n":1}', '{"n":1}']);
  const hit = await get();
  assert.equal(hit.body, results[0].body);
  assert.equal(hit.headers['x-request-id'], undefined);
  assert.equal(upstream.count, 1);
  await get('b'); await get('a','beta'); await get('a','alpha','2'); await get('a','alpha','1','*/*');
  assert.equal(upstream.count, 5);
});

test('models respect cache directives, cookies, invalid JSON and non-200 responses', async t => {
  const { port, upstream } = await setup(t, (req, res) => {
    res.setHeader('content-type', 'application/json');
    const mode = req.url.split('?')[1];
    if (mode === 'error') res.statusCode = 401;
    if (mode === 'cookies') res.setHeader('Set-Cookie', ['a=1', 'b=2']);
    if (mode === 'vary') res.setHeader('Vary', '*');
    if (mode === 'private' || mode === 'no-store' || mode === 'no-cache' || mode === 'max-age=0') res.setHeader('cache-control', mode);
    res.end(mode === 'invalid' ? '{' : '{}');
  });
  for (const mode of ['error','cookies','vary','private','no-store','no-cache','max-age=0','invalid','request']) {
    const start = upstream.count;
    for (let i=0; i<2; i++) {
      const r = await request(port, { method: 'GET', path: '/models?' + mode, headers: mode==='request' ? {'cache-control':'no-cache'} : {} });
      if (mode === 'cookies') assert.deepEqual(r.headers['set-cookie'], ['a=1','b=2']);
    }
    assert.equal(upstream.count - start, 2, mode);
  }
});

test('upstream max-age shortens model cache TTL', async t => {
  const { port, upstream } = await setup(t, (_,res) => {
    res.writeHead(200, { 'content-type':'application/json', 'cache-control':'max-age=1' });
    res.end('{}');
  });
  await request(port, { method:'GET', path:'/models' });
  await delay(1050);
  await request(port, { method:'GET', path:'/models' });
  assert.equal(upstream.count, 2);
});

for (const phase of ['headers','content']) {
  test(phase + ' timeout retries within the hold before output', async t => {
    const { port, upstream, log } = await setup(t, (_, res, n) => {
      if (n > 1) return res.end(OK);
      if (phase === 'content') res.write(sse('response.created'));
    }, ['--headers-timeout', '1', '--attempt-timeout', '2', '--hold','6']);
    const r = await request(port);
    assert.equal(r.body, OK);
    assert.equal(upstream.count, 2);
    assert.ok(log().includes(phase + '_timeout'));
  });
}

test('attempt timeout does not cut a committed tool call', async t => {
  const { port, upstream, log } = await setup(t, async (_, res) => {
    res.write(sse('response.output_item.added', { item: { type: 'function_call' } }));
    await delay(1250);
    res.end(sse('response.completed'));
  }, ['--attempt-timeout','1']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  await delay(80);
  const s = summaryOf(log());
  assert.equal(upstream.count, 1);
  assert.equal(s.first_activity, 'function_call');
  assert.ok(Number.isFinite(s.first_activity_ms));
  assert.equal(s.first_text_ms, null);
});

test('Retry-After zero is delayed and retried without enabling overload delays', async t => {
  const { port, upstream } = await setup(t, (_, res, n) =>
    n === 1 ? route429(res, { 'retry-after':'0' }) : res.end(OK));
  const r = await request(port);
  assert.equal(upstream.count, 2);
  assert.ok(r.firstByteMs >= 1280);
  assert.equal(r.body, OK);
});

test('sliding limit charges initial and repeated POST, not GET; queued work expires', async t => {
  const { port, upstream } = await setup(t, (req, res, n) => {
    if (req.method === 'GET') return res.end('{}');
    res.end(n === 1 ? OVERLOAD : OK);
  }, ['--max-rpm','2','--hold','4']);
  assert.equal((await request(port)).body, OK);
  const queued = request(port);
  assert.equal((await request(port,{method:'GET',path:'/models'})).status, 200);
  assert.equal((await queued).status, 504);
  assert.equal(upstream.count, 3);
});

test('rotation keeps recent archives and report reads them plus the legacy .1 file', async t => {
  const { writeFile, utimes, readdir } = await import('node:fs/promises');
  const { spawnSync } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const { port, relay } = await setup(t, (_, res) => res.end(OK));
  const file = join(relay.spawnargs[1], '..', 'relay.log');
  const ts = new Date().toISOString().slice(0,19).replace('T',' ') + '+00:00';
  const line = ts + ' request_summary ' + JSON.stringify({ method:'POST', path:'/responses', attempts:1,
    refused:0, response_completed:true, outcome:'completed' }) + '\n';
  const expired = file + '.' + (Date.now() - 80 * 3600000);
  await writeFile(expired, line);
  await utimes(expired, 1, 1);
  await writeFile(file + '.1', line);
  await writeFile(file, line + 'x'.repeat(2097152) + '\n');
  await request(port);
  await delay(100);
  const names = await readdir(join(file,'..'));
  assert.equal(names.filter(n => /^relay\.log\.\d{13}$/.test(n)).length, 1);
  assert.ok(names.includes('relay.log.1'));
  const r = spawnSync(process.execPath, [fileURLToPath(new URL('./relay_status.mjs', import.meta.url)), '--log', file], { encoding:'utf8' });
  assert.match(r.stdout, /Вызовов модели \(POST \/responses\): 3/);
});

test('cache reports multiple reasons without retaining any cookie or credentials in logs', async t => {
  const { port, log } = await setup(t, (_, res, n) => {
    res.setHeader('content-type', 'application/json');
    if (n === 1) {
      res.setHeader('cache-control', 'private, no-store');
      res.setHeader('set-cookie', ['a=COOKIE_SECRET', 'b=COOKIE_SECRET']);
    }
    res.end(n === 2 ? '{' : '{}');
  });
  for (let i=0; i<5; i++) {
    const headers = { authorization: 'Bearer AUTH_SECRET' };
    if (i === 2) headers['if-none-match'] = '"ETAG_SECRET"';
    await request(port, {method: 'GET', path: '/models', headers});
  }
  await delay(80);
  const rows = log().split('\n').filter(l => l.includes('request_summary {')).map(l => JSON.parse(l.slice(l.indexOf('{'))));
  assert.deepEqual(rows.map(s => s.models_cache), ['miss','miss','bypass','miss','hit']);
  assert.deepEqual(rows[0].cache_reasons, ['private','no-store','set-cookie']);
  assert.deepEqual(rows[1].cache_reasons, ['invalid_json']);
  assert.deepEqual(rows[2].cache_reasons, ['conditional']);
  assert.equal(rows[3].cache_stored, true);
  assert.equal(rows[4].cache_reasons, undefined);
  assert.doesNotMatch(log(), /SECRET/);
});

for (const suppress of [true, false]) {
  test('ETag experiment preserves model-list ETag, SSE bytes and other headers, suppress=' + suppress, async t => {
    const { port, log } = await setup(t, (req,res) => {
      res.setHeader('X-Models-Etag','W/"version-a"');
      res.setHeader('ETag','W/"version-b"');
      res.setHeader('x-request-id','test-id');
      res.end(req.method === 'GET' ? '{}' : OK);
    }, suppress ? ['--suppress-models-etag'] : []);
    const r = await request(port);
    assert.equal(r.headers['x-models-etag'],suppress ? undefined : 'W/"version-a"');
    assert.equal(r.headers.etag,'W/"version-b"');
    assert.equal(r.headers['x-request-id'],'test-id');
    assert.equal(r.body,OK);
    const list = await request(port,{method:'GET',path:'/models?client_version=test'});
    assert.equal(list.headers.etag,'W/"version-b"');
    assert.equal(list.headers['x-models-etag'],'W/"version-a"');
    await delay(60);
    assert.equal(summaryOf(log()).models_etag,suppress ? 'suppressed':'forwarded');
    assert.doesNotMatch(log(),/version-a|version-b/);
  });
}
test('gzip-post preserves original bytes, retries identical compressed body, skips small requests', async t => {
  const { gunzipSync } = await import('node:zlib');
  const { port, upstream, log } = await setup(t, (_,res,n)=>res.end(n===1 ? OVERLOAD : OK),['--gzip-post']);
  const body = JSON.stringify({model:'test',input:'ёж'.repeat(25000)});
  assert.equal((await request(port,{body})).body,OK);
  await delay(60);
  const [a,b] = upstream.requests;
  assert.equal(a.headers['content-encoding'],'gzip');
  assert.equal(gunzipSync(a.raw).toString(),body);
  assert.deepEqual(a.raw,b.raw);
  assert.equal(summaryOf(log()).gzip_bytes,a.raw.length);
  assert.equal(summaryOf(log()).req_bytes,Buffer.byteLength(body));
  await request(port);
  assert.equal(upstream.requests[2].headers['content-encoding'],undefined);
});

// ---- adaptive spare copy (--hedge-rpm)
const responseSummary = (text) => JSON.parse(text.match(/request_summary (\{.*"path":"\/responses".*\})/)[1]);
const attemptsOf = (text) => [...text.matchAll(/attempt_summary (\{.*\})/g)].map((m) => JSON.parse(m[1]));

test('--hedge-rpm: a refused call gets a spare copy and the faster one wins', { timeout: 15000 }, async (t) => {
  const closed = [];
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.on('close', () => { if (!res.writableFinished) closed.push(n); });
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) return res.end(OVERLOAD);
    if (n === 2) { await delay(8000); if (!res.destroyed) res.end(OVERLOAD); return; }
    await delay(150);
    res.end(OK);
  }, ['--hedge-rpm', '12', '--hedge-delay', '100']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.ok(!r.body.includes('server_is_overloaded'));
  await delay(400);
  assert.equal(upstream.count, 3);
  assert.deepEqual(closed, [2]);
  const s = responseSummary(log());
  assert.equal(s.hedges, 1);
  assert.equal(s.won_by_hedge, true);
  assert.equal(s.won_attempt, 3);
  assert.equal(s.refused, 1);
  assert.equal(attemptsOf(log()).filter((a) => a.hedge).length, 1);
});

test('--hedge-rpm: no copy before the first refusal and none by default', { timeout: 20000 }, async (t) => {
  for (const args of [['--hedge-rpm', '12'], []]) {
    const { port, upstream } = await setup(t, async (req, res, n) => {
      res.setHeader('content-type', 'text/event-stream');
      res.write(sse('response.created'));
      if (args.length === 0 && n === 1) return res.end(OVERLOAD);
      await delay(700);
      res.end(OK);
    }, args);
    const r = await request(port);
    assert.ok(r.body.includes('response.completed'));
    assert.equal(upstream.count, args.length ? 1 : 2);
  }
});

test('--hedge-before: a silent first attempt gets one bounded spare copy', { timeout: 12000 }, async (t) => {
  const closed = [];
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) {
      const timer = setInterval(() => res.write(': keep-alive\n\n'), 40);
      res.on('close', () => { clearInterval(timer); closed.push(n); });
      return;
    }
    await delay(80);
    res.end(OK);
  }, ['--hedge-rpm', '12', '--hedge-before', '250']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  await delay(120);
  assert.equal(upstream.count, 2);
  assert.deepEqual(closed, [1]);
  const s = responseSummary(log());
  assert.equal(s.hedges, 1);
  assert.equal(s.won_by_hedge, true);
  assert.equal(s.won_attempt, 2);
});

test('--hedge-before: no spare copy when the primary answers before the silence delay', { timeout: 12000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    await delay(100);
    res.end(OK);
  }, ['--hedge-rpm', '12', '--hedge-before', '400']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  await delay(500);
  assert.equal(upstream.count, 1);
  assert.equal(responseSummary(log()).hedges, undefined);
});

test('--hedge-before: the earliest eligible spare-copy timer wins', { timeout: 12000 }, async (t) => {
  const closed = [];
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) {
      const timer = setInterval(() => res.write(': keep-alive\n\n'), 40);
      res.on('close', () => { clearInterval(timer); closed.push(n); });
      return;
    }
    await delay(60);
    res.end(OK);
  }, ['--hedge-rpm', '12', '--hedge-after', '0', '--hedge-delay', '100', '--hedge-before', '5000']);
  const started = Date.now();
  const r = await request(port, { timeout: 2500 });
  assert.ok(r.body.includes('response.completed'));
  assert.equal(upstream.count, 2);
  assert.ok(Date.now() - started < 2000, 'spare copy waited for the slower silence timer');
  await delay(80);
  assert.deepEqual(closed, [1]);
  const s = responseSummary(log());
  assert.equal(s.hedges, 1);
  assert.equal(s.won_by_hedge, true);
});

test('--hedge-before: warns when hedgeRpm is disabled', async (t) => {
  const { log } = await setup(t, (req, res) => res.end(), ['--hedge-before', '500']);
  assert.match(log(), /warning: hedgeBefore=500ms is ignored/);
});

test('--hedge-rpm: a busy minute blocks the copy, the ordinary retry still works', { timeout: 15000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) return res.end(OVERLOAD);
    await delay(1500);
    res.end(OK);
  }, ['--hedge-rpm', '2']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.equal(upstream.count, 2);
  await delay(100);
  assert.equal(responseSummary(log()).hedges, undefined);
});

test('--hedge-rpm: when both copies are refused the call goes on, copies do not use up --max', { timeout: 20000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) return res.end(OVERLOAD);
    if (n <= 3) { await delay(n === 2 ? 2300 : 2200); return res.end(OVERLOAD); }
    await delay(100);
    res.end(OK);
  }, ['--hedge-rpm', '3', '--max', '3']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.equal(upstream.count, 4);
  await delay(100);
  const s = responseSummary(log());
  assert.equal(s.hedges, 1);
  assert.equal(s.refused, 3);
});

test('--hedge-rpm: all refused -> give-up returns the overload frame; a leaving client cancels both copies', { timeout: 25000 }, async (t) => {
  const a = await setup(t, (req, res) => { res.setHeader('content-type', 'text/event-stream'); res.end(OVERLOAD); },
    ['--hedge-rpm', '12', '--max', '2']);
  const r = await request(a.port);
  assert.ok(r.body.includes('server_is_overloaded'));
  const closed = [];
  const b = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) return res.end(OVERLOAD);
    res.on('close', () => closed.push(n));
  }, ['--hedge-rpm', '12']);
  const req = http.request({ host: '127.0.0.1', port: b.port, method: 'POST', path: '/responses' });
  req.on('error', () => {});
  req.end('{"model":"gpt-6.2-sol"}');
  await delay(3500);
  req.destroy();
  await delay(400);
  assert.equal(b.upstream.count, 3);
  assert.deepEqual(closed.sort(), [2, 3]);
});

test('queue heartbeats do not use up the prelude limit; a timeout records where the stream stopped', { timeout: 20000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) {
      for (let i = 0; i < 12; i++) { res.write(': keep-alive\n\n' + sse('keepalive')); await delay(10); }
      return res.end(OVERLOAD);
    }
    if (n === 2) { res.write(': keep-alive\n\n'); return; }
    res.end(OK);
  }, ['--prelude-events', '4', '--attempt-timeout', '1']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.ok(!r.body.includes('server_is_overloaded'));
  assert.equal(upstream.count, 3);
  const [first, second] = attemptsOf(log());
  assert.equal(first.heartbeats, 24);
  assert.equal(second.reason, 'content_timeout');
  assert.equal(second.last_event, 'response.created');
  assert.equal(second.heartbeats, 1);
  assert.ok(second.last_heartbeat_ms >= second.last_event_ms);
});

test('--prelude-idle retries a stream that only sends heartbeats before output', { timeout: 12000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) {
      const timer = setInterval(() => res.write(': keep-alive\n\n'), 40);
      res.on('close', () => clearInterval(timer));
      return;
    }
    res.end(OK);
  }, ['--prelude-idle', '1', '--attempt-timeout', '4']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  assert.equal(upstream.count, 2);
  const first = attemptsOf(log()).find((a) => a.attempt === 1);
  assert.equal(first.reason, 'prelude_idle_timeout');
  assert.ok(first.heartbeats > 0);
});

test('--prelude-idle retries when attempt timeout is disabled or clipped to hold', { timeout: 20000 }, async (t) => {
  for (const args of [['--attempt-timeout', '0', '--hold', '8'], ['--attempt-timeout', '30', '--hold', '10']]) {
    const { port, upstream, log } = await setup(t, async (req, res, n) => {
      res.setHeader('content-type', 'text/event-stream');
      res.write(sse('response.created'));
      if (n === 1) {
        const timer = setInterval(() => res.write(': keep-alive\n\n'), 40);
        res.on('close', () => clearInterval(timer));
        return;
      }
      res.end(OK);
    }, ['--prelude-idle', '1', '--max', '3', ...args]);
    const r = await request(port);
    assert.ok(r.body.includes('response.completed'), `expected retry with ${args.join(' ')}: ${r.status} ${r.body}`);
    assert.equal(upstream.count, 2);
    const first = attemptsOf(log()).find((a) => a.attempt === 1);
    assert.equal(first.reason, 'prelude_idle_timeout');
  }
});

test('--prelude-idle: useful events reset the timer and commit disarms it', { timeout: 15000 }, async (t) => {
  const { port, upstream, log } = await setup(t, async (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    for (let i = 0; i < 4; i++) { await delay(350); res.write(sse('response.in_progress')); }
    res.write(sse('response.output_text.delta', { delta: 'ok' }));
    await delay(1200);
    res.end(sse('response.completed', { response: { id: 'resp_slow_prelude' } }));
  }, ['--prelude-idle', '1', '--attempt-timeout', '8']);
  const r = await request(port);
  assert.equal(r.status, 200);
  assert.equal(upstream.count, 1);
  assert.ok(r.body.includes('response.completed'));
  const attempt = attemptsOf(log()).find((a) => a.attempt === 1);
  assert.equal(attempt.result, 'output');
});

test('images are counted, their data never reaches the log', async (t) => {
  const { port, log } = await setup(t, (req, res) => { res.setHeader('content-type', 'text/event-stream'); res.end(OK); });
  const image_url = 'data:image/png;base64,U0VDUkVUSU1BR0U=';
  await request(port, { body: JSON.stringify({ model: 'gpt-6.2-sol', input: [
    { type: 'message', content: [{ type: 'input_text', text: 'x' }, { type: 'input_image', image_url }] },
    { type: 'function_call_output', output: [{ type: 'input_image', image_url }] },
    { type: 'function_call_output', output: 'plain' }] }) });
  await delay(100);
  const s = responseSummary(log());
  assert.equal(s.input_images, 2);
  assert.equal(s.image_bytes, 2 * image_url.length);
  assert.ok(!log().includes('U0VDUkVU'));
});

test('config API validates and reports the spare-copy settings', async (t) => {
  const { port } = await setup(t, (req, res) => res.end());
  const post = (body) => request(port, { path: '/_relay/config', body: JSON.stringify(body),
    headers: { 'content-type': 'application/json', 'x-relay-ui': '1', origin: `http://127.0.0.1:${port}` } });
  assert.equal((await post({ hedgeRpm: -1 })).status, 400);
  assert.equal((await post({ hedgeRpm: 12, hedgeAfter: 2, hedgeBefore: 250, preludeIdle: 9 })).status, 200);
  const cfg = JSON.parse((await request(port, { method: 'GET', path: '/_relay/config' })).body);
  const c = cfg.config ?? cfg;
  assert.equal(c.hedgeRpm, 12);
  assert.equal(c.hedgeAfter, 2);
  assert.equal(c.hedgeBefore, 250);
  assert.equal(c.preludeIdle, 9);
});

test('the dashboard icon is answered locally', async (t) => {
  const { port, upstream } = await setup(t, (req, res) => res.end());
  assert.equal((await request(port, { method: 'GET', path: '/favicon.ico' })).status, 204);
  assert.equal(upstream.count, 0);
});

test('--hedge-rpm: a refused main attempt is replaced at once even when there is no room for copies', { timeout: 20000 }, async (t) => {
  const closed = [], starts = [];
  let refusedAt;
  const { port, upstream, log } = await setup(t, async (req, res, n) => {
    starts[n] = Date.now();
    res.on('close', () => { if (!res.writableFinished) closed.push(n); });
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) return res.end(OVERLOAD);
    if (n === 2) { await delay(2300); refusedAt = Date.now(); return res.end(OVERLOAD); }
    if (n === 3) { await delay(9000); if (!res.destroyed) res.end(OK); return; }
    await delay(100);
    res.end(OK);
  }, ['--hedge-rpm', '3']);
  const r = await request(port);
  assert.ok(r.body.includes('response.completed'));
  await delay(200);
  assert.equal(upstream.count, 4);
  assert.ok(starts[4] - refusedAt < 1500, `replacement waited ${starts[4] - refusedAt} ms`);
  assert.deepEqual(closed, [3]);
  const s = responseSummary(log());
  assert.equal(s.hedges, 1);
  assert.equal(s.won_attempt, 4);
  assert.equal(s.won_by_hedge, undefined);
  assert.equal(s.retries, 2);
});

test('config API rejects non-number integer fields instead of coercing empty or boolean values', async (t) => {
  const { port } = await setup(t, (req, res) => res.end());
  const post = (body) => request(port, {
    path: '/_relay/config', body: JSON.stringify(body),
    headers: { 'content-type': 'application/json', 'x-relay-ui': '1', origin: `http://127.0.0.1:${port}` },
  });
  for (const bad of [{ maxRpm: '' }, { headersTimeout: null }, { idle: false }, { max: true }, { hold: '240' }]) {
    const r = await post(bad);
    assert.equal(r.status, 400, JSON.stringify(bad));
    assert.equal(JSON.parse(r.body).ok, false);
  }
});

test('cancelled spare copies do not overwrite lastDecision for the next request', { timeout: 12000 }, async (t) => {
  const { port, log } = await setup(t, async (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    if (n === 1) {
      const timer = setInterval(() => res.write(': keep-alive\n\n'), 40);
      res.on('close', () => clearInterval(timer));
      return;
    }
    if (n === 2) { await delay(80); return res.end(OK); }
    res.end(OK);
  }, ['--hedge-rpm', '12', '--hedge-before', '200']);
  assert.ok((await request(port)).body.includes('response.completed'));
  await delay(150);
  assert.ok((await request(port)).body.includes('response.completed'));
  await delay(100);
  const rows = attemptsOf(log());
  const winnerRow = rows.find((a) => a.attempt === 2 && a.result === 'output');
  const nextReqRow = rows.find((a) => a.seq === 3);
  assert.ok(winnerRow && nextReqRow);
  assert.equal(nextReqRow.previous_seq, winnerRow.seq);
});

test('relay_status handles hedge-won calls, missing log dir, and prelude_idle without events', async () => {
  const { execFileSync } = await import('node:child_process');
  const { fileURLToPath } = await import('node:url');
  const script = fileURLToPath(new URL('./relay_status.mjs', import.meta.url));
  const work = await mkdtemp(join(tmpdir(), 'codex-relay-status-extra-'));
  try {
    let missingCode = 0;
    try { execFileSync(process.execPath, [script, '--log', join(work, 'no-such-dir', 'relay.log')], { encoding: 'utf8' }); }
    catch (e) { missingCode = e.status; }
    assert.equal(missingCode, 2);

    const logFile = join(work, 'relay.log');
    const p = (n) => String(n).padStart(2, '0');
    const d = new Date(Date.now() - 60e3);
    const off = -d.getTimezoneOffset();
    const ts = `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}${off >= 0 ? '+' : '-'}${p(Math.floor(Math.abs(off) / 60))}:${p(Math.abs(off) % 60)}`;
    const lines = [
      `${ts} attempt_summary ${JSON.stringify({ run: 'r', seq: 1, request_id: 'q1', attempt: 1, started: d.getTime(), elapsed_ms: 15000, headers_ms: 500, last_event_ms: null, heartbeats: 2, last_heartbeat_ms: 12000, result: 'other', reason: 'prelude_idle_timeout' })}`,
      `${ts} request_summary ${JSON.stringify({ method: 'POST', path: '/responses', attempts: 2, retries: 0, refused: 0, hedges: 1, won_by_hedge: true, response_completed: true, outcome: 'completed', first_event_ms: 8500 })}`,
    ];
    await writeFile(logFile, lines.join('\n') + '\n');
    let out = '', code = 0;
    try { out = execFileSync(process.execPath, [script, '--log', logFile, '--hours', '1'], { encoding: 'utf8' }); }
    catch (e) { out = e.stdout; code = e.status; }
    assert.equal(code, 1);
    assert.match(out, /прошли с первой попытки:\s+0 /);
    assert.match(out, /ускорено запасной копией:\s+1 /);
    assert.match(out, /Таймауты ожидания вывода: 1/);
  } finally {
    await rm(work, { recursive: true, force: true });
  }
});

test('transient pre-output SSE server_error retries up to 2 times then passes through', { timeout: 15000 }, async (t) => {
  const srvErr = 'event: error\n' + `data: ${JSON.stringify({ type: 'error', error: { type: 'server_error', code: 'server_error', message: 'You can retry' } })}\n\n`;
  const a = await setup(t, (req, res, n) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    res.end(n <= 2 ? srvErr : OK);
  }, ['--max', '10']);
  const okRes = await request(a.port);
  assert.equal(a.upstream.count, 3);
  assert.ok(okRes.body.includes('response.completed'));
  assert.ok(!okRes.body.includes('You can retry'));

  const b = await setup(t, (req, res) => {
    res.setHeader('content-type', 'text/event-stream');
    res.write(sse('response.created'));
    res.end(srvErr);
  }, ['--max', '10']);
  const failRes = await request(b.port);
  assert.equal(b.upstream.count, 3);
  assert.ok(failRes.body.includes('server_error'));
});

test('large payloads receive adaptive headersTimeout headroom without tripping headers_timeout', { timeout: 10000 }, async (t) => {
  const { port, upstream } = await setup(t, async (req, res) => {
    await delay(1400);
    res.setHeader('content-type', 'text/event-stream');
    res.end(OK);
  }, ['--headers-timeout', '1', '--attempt-timeout', '4']);
  const largeBody = JSON.stringify({ model: 'gpt-6.3-astra', input: 'x'.repeat(300 * 1024) });
  const r = await request(port, { body: largeBody });
  assert.equal(r.status, 200);
  assert.equal(upstream.count, 1);
  assert.ok(r.body.includes('response.completed'));
});

test('--hedge-before skips speculative spare copy in a calm regime (<20% recent overload)', { timeout: 15000 }, async (t) => {
  let reqCount = 0;
  const { port, upstream, log } = await setup(t, async (req, res) => {
    reqCount++;
    res.setHeader('content-type', 'text/event-stream');
    if (reqCount <= 10) return res.end(OK);
    res.write(sse('response.created'));
    await delay(450);
    res.end(OK);
  }, ['--max-rpm', '0', '--hedge-rpm', '12', '--hedge-before', '150']);
  for (let i = 0; i < 10; i++) {
    assert.ok((await request(port)).body.includes('response.completed'));
  }
  const calmRes = await request(port);
  assert.ok(calmRes.body.includes('response.completed'));
  await delay(100);
  assert.equal(upstream.count, 11);
  const s = summaryOf(log());
  assert.equal(s.hedges, undefined);
  assert.equal(s.hedge_before_skipped, 'calm_regime');
});
