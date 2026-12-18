# Operations guide

This guide covers a local deployment of Codex Retry Relay. It assumes the
client and relay run on the same machine.

## Start and stop

Run the relay directly while developing.

```powershell
node codex_retry_relay.mjs --port 8787
```

On Windows, use the supervisor when the relay should stay available after a
process failure.

```powershell
.\start.cmd
.\stop.cmd
```

Confirm readiness with the local health endpoint.

```powershell
curl.exe --noproxy 127.0.0.1 http://127.0.0.1:8787/_relay/health
```

An HTTP 200 response means the Node process is listening. It does not verify
upstream authentication or a completed model call.

## Client integration

The client must use the responses wire API and disable WebSocket upgrades.
Keep the upstream authentication settings in the client profile. The relay
forwards the relevant headers and does not ask for a second token.

Use the client health check before starting a long turn. A dead relay leaves
the configured local port unavailable, so a client profile that points at the
relay should be enabled only while the process is supervised.

## Monitoring

The dashboard at `http://127.0.0.1:8787/` shows a rolling view of recent
requests and live queue state. The JSON API is convenient for scripts.

```powershell
curl.exe --noproxy 127.0.0.1 "http://127.0.0.1:8787/_relay/stats?window=1h"
```

The most useful first checks are

1. `active` and `runtime.queuePending`
2. `kpi.successRate` and `kpi.firstTryRate`
3. `kpi.overloadRate`, `kpi.route429Count`, and `kpi.timeoutsTotal`
4. `kpi.responseBytes` and the Request list's Response column for response sizes
5. `recentRequests` for the final outcome and retry count

Do not treat a high overload count as proof of a specific server shard. The
relay can observe the response code and timing, but it cannot identify the
upstream compute pool.

## Log rotation and reports

`relay.log` contains one timestamped event per line. The relay rotates the
file near 2 MiB and keeps recent timestamped archives. The status report reads
the current file and matching archives.

```powershell
node relay_status.mjs --minutes 30
node relay_status.mjs --hours 6 --min-requests 30
node relay_status.mjs --log C:\path\to\relay.log --hours 24
```

The report uses `request_summary` and `attempt_summary` fields. It skips old
log lines that do not contain a full timestamp. Its conclusion is an
observation over the selected window, not a guarantee about future capacity.

## Tuning order

Change one policy at a time and compare a similar traffic window.

1. Keep `--parallel 1` while measuring retry behaviour.
2. Set `--max-rpm` below the locally observed safe rate. `0` removes the
   sliding limit and is useful only for a controlled test.
3. Increase `--hold` only when a longer pre-output budget is acceptable.
4. Use `--respect-retry-after` when the upstream hint is known to be useful.
5. Enable `--gzip-post` for large request bodies after checking CPU and
   upstream compatibility.
6. Keep `--hedge-rpm` at `0` unless you are running a measured trial. In a short
   live trial on 2026-12-13 the spare copy usually failed together with the main
   attempt, sends per call rose, and attempts with a copy alongside timed out
   more often. The sample was small and the service was degraded, so this is a
   caution, not proof. Compare `hedges`, `won_by_hedge` and timeouts.
7. Use `--parallel` or `--hedge-delay` only after measuring the extra
   upstream traffic.
8. Treat `--hedge-before` and `--prelude-idle` as opt-in experiments. Both can
   add real upstream attempts or sends; compare `hedges`, `won_by_hedge`,
   timeouts, and `prelude_idle_timeout` attempt reasons before keeping them
   enabled.

The default model rotation is disabled. Enable `--rotate` explicitly when
switching models is part of the intended policy.

## Shutdown behaviour

When a client disconnects, the relay aborts active upstream attempts and removes
queued work. A supervisor restart closes the local dashboard stream and exits
with a non-zero status so the supervisor can start a fresh process.

## Rollback

To bypass the relay, stop the supervisor and restore the client provider that
was active before the relay. Remove the relay provider block from the client
configuration, then restart the client. Keep the log files only if they are
needed for a local incident review.

## Incident checklist

Capture only metadata needed for support or debugging.

- Local timestamp and timezone
- Model name and client plan, when relevant
- HTTP status or SSE error code
- `request_id` and `upstream_request_id`
- Relay version or Git commit
- Retry count and final outcome

Do not share authorization headers, cookies, request bodies, response text, or
the saved proxy URL.
