// Optional isolated integration check: node probe_budget.mjs <path-to-codex> [retry-after-seconds]
import http from 'node:http';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { mkdtemp, copyFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const executable = process.argv[2];
if (!executable) throw Error('Specify the Codex CLI executable');
const seconds = Number(process.argv[3] ?? 350);
const work = await mkdtemp(join(tmpdir(), 'relay-local-probe-'));
const listen = async server => {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
};
const calls = [];
const server = http.createServer((req, res) => {
  req.resume();
  if (req.method !== 'POST' || !req.url.startsWith('/responses')) {
    res.writeHead(404); res.end('{}'); return;
  }
  calls.push(Date.now());
  res.writeHead(200, { 'content-type': 'text/event-stream' });
  const data = calls.length === 1 ? [
    { type: 'error', sequence_number: 1, error: { code: 'server_is_overloaded',
      type: 'service_unavailable_error', message: 'Our servers are currently overloaded. Please try again later.',
      headers: { 'retry-after': String(seconds) } } }
  ] : [{ type: 'response.completed', response: { id: 'resp_local', status: 'completed', output: [] } }];
  res.end(data.map(d => 'event: ' + d.type + '\ndata: ' + JSON.stringify(d) + '\n\n').join(''));
});
const children = [];
function child(bin, args) {
  const env = { ...process.env, CODEX_HOME: work, NO_PROXY: '127.0.0.1,localhost', RUST_LOG: 'warn', GIT_ALLOW_PROTOCOL: 'file', GIT_TERMINAL_PROMPT: '0' };
  for (const k of Object.keys(env)) if (/^(OPENAI_|CHATGPT_|CODEX_API_|HTTP_PROXY|HTTPS_PROXY|ALL_PROXY)/i.test(k)) delete env[k];
  // Keep background plugin catalogue requests off the network during the probe.
  env.HTTP_PROXY = env.HTTPS_PROXY = env.ALL_PROXY = 'http://127.0.0.1:1';
  const p = spawn(bin, args, { cwd: work, env, windowsHide: true, stdio: ['ignore','pipe','pipe'] });
  children.push(p);
  p.output = '';
  for (const pipe of [p.stdout,p.stderr]) pipe.on('data', c => p.output += c);
  return p;
}
try {
  const up = await listen(server);
  const tmp = http.createServer();
  const port = await listen(tmp);
  await new Promise(resolve => tmp.close(resolve));
  for (const name of ['codex_retry_relay.mjs', 'relay_policy.mjs', 'relay_ui.mjs']) {
    await copyFile(new URL('./' + name, import.meta.url), join(work, name));
  }
  const relay = child(process.execPath, ['codex_retry_relay.mjs', '--port', String(port), '--up', 'http://127.0.0.1:' + up, '--max','1']);
  for (let i=0; i<100 && !relay.output.includes('relay listening'); i++) await delay(30);
  if (!relay.output.includes('relay listening')) throw Error('Test relay not ready');
  const provider = 'model_providers.localprobe={name="localprobe",base_url="http://127.0.0.1:' + port +
    '",wire_api="responses",requires_openai_auth=false,supports_websockets=false,stream_max_retries=1,request_max_retries=1}';
  const cli = child(executable, ['exec','--ephemeral','--ignore-user-config','--ignore-rules','--skip-git-repo-check',
    '--sandbox','read-only','--json','-c','model_provider="localprobe"','-c',provider,'-c','analytics.enabled=false','-c','features.plugins=false','-c','features.recommended_plugins=false',
    '-m','gpt-6.3-astra','Respond OK without using tools.']);
  const until = Date.now() + 15000;
  while (Date.now() < until && cli.exitCode === null && calls.length < 2) await delay(100);
  console.log({seconds, calls: calls.length, retryMs: calls[1] ? calls[1]-calls[0] : null, exitCode: cli.exitCode,
    exhausted: relay.output.includes('giving up'), observedMs: calls.length ? Date.now()-calls[0] : 0});
  console.log(cli.output.split('\n').filter(l=>/retrying response stream|retry-after|error|reconnecting/i.test(l)).slice(-4).map(l=>l.slice(-350)));
  if (!relay.output.includes('giving up') || !calls.length ||
      (seconds < 10 && (calls.length !== 2 || calls[1] - calls[0] < seconds * 1000 - 100))) process.exitCode = 1;
} finally {
  for (const p of children.reverse()) if (p.exitCode === null && !p.signalCode && p.pid) {
    const exit = once(p, 'exit'); p.kill(); await exit;
  }
  server.closeAllConnections();
  server.close();
  await rm(work, { recursive:true, force:true, maxRetries:12, retryDelay:200 });
}
