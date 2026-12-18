# Codex Retry Relay

[Русская версия](README.ru.md)

Codex Retry Relay is a small localhost HTTP and SSE relay for the Codex
responses endpoint. It keeps transient upstream failures away from the client
when the server reports an overload before model output starts.

![Codex Retry Relay web-панель](docs/assets/web-panel.png)

The relay is intentionally conservative. It retries only requests that are
safe to classify as transient, keeps the original request bytes for every
retry, streams the winning response byte-for-byte, and records timing metadata
without storing request text or authorization values.

> This is an independent community tool. It is not an OpenAI product. The
> `chatgpt.com/backend-api/codex` endpoint is an internal service and can
> change without notice. Use the relay only with accounts and traffic you are
> authorized to operate.

## Highlights

- Retries overload responses delivered as SSE errors, HTTP 502, HTTP 503, and
  HTTP 504 before the first model output.
- Preserves service events until output is committed, so an overload frame is
  not exposed as a successful answer.
- Applies a shared request-rate window, a retry token bucket, route-limit
  cooldowns, queue timeouts, and client cancellation.
- Supports sequential retries, bounded parallel hedges, optional model
  rotation, optional request gzip, and an HTTP proxy.
- Coalesces eligible `GET /models` calls and keeps a bounded in-memory cache
  when upstream cache directives allow it.
- Provides a local English dashboard with live statistics, configuration
  updates, request history, and an event stream.
- Runs with Node.js alone. The optional Undici dependency enables longer connection reuse.

## Requirements

- Node.js 22 or newer
- A Codex client configured to use HTTP and SSE
- Windows helper scripts are optional. The relay itself runs on any platform
  supported by Node.js.

## Quick start

Run `npm ci --ignore-scripts` in the project directory to enable the optional
HTTP/1.1 pool. Direct connections can stay idle for up to 15 seconds.
The server can close them earlier. The startup log shows
`directKeepAlive=15000ms` when enabled and `directKeepAlive=builtin` for
standalone copies. On reused connections `socket_age_ms` measures time since
the first observed send, including active transfers.

Start the relay with the default upstream.

```powershell
node codex_retry_relay.mjs
```

The default listener is `http://127.0.0.1:8787`. Check the local process with

```powershell
curl.exe --noproxy 127.0.0.1 http://127.0.0.1:8787/_relay/health
```

Open `http://127.0.0.1:8787/` for the dashboard. The dashboard is bound to the
loopback interface and does not contact the upstream when you view it.

Point the client at the relay with settings equivalent to these.

```toml
model_provider = "codex_relay"

[model_providers.codex_relay]
name = "codex_relay"
base_url = "http://127.0.0.1:8787"
wire_api = "responses"
requires_openai_auth = true
supports_websockets = false
```

`supports_websockets = false` is required because the relay implements the
HTTP and SSE path only. Client-side retries are separate from relay retries.

## Windows helpers

`start.cmd` starts `relay-hidden.vbs`, waits for the health endpoint, and
returns a non-zero status if the process does not become ready.

`relay-hidden.vbs` runs Node without a console window and restarts it after a
non-zero exit. `stop.cmd` stops the supervisor and the relay process.

`pro-status.cmd` runs `relay_status.mjs` over the last 30 minutes. Its exit
codes are useful for scripts.

| Exit code | Meaning |
| ---: | --- |
| `0` | Recent calls completed on their first attempt and no overload signal was observed. |
| `1` | At least one call succeeded only after a retry. |
| `2` | The log has too little data or contains an unresolved failure. |

The helper scripts use `127.0.0.1` and do not modify client credentials.

## Request handling

For `POST /responses`, the relay follows this sequence.

1. Read and bound the request body.
2. Enqueue the model call under the shared request-rate and route cooldown
   policies.
3. Start one or more upstream attempts with the original bytes.
4. Hold service and unknown SSE events until a content event is seen.
5. Retry a classified transient failure when the attempt and time budgets
   allow it.
6. Commit the first attempt that produces model output. Cancel losing parallel
   attempts.
7. Stream the committed bytes to the client and record a summary.

`GET /models` and other non-model requests are forwarded once, except for the
eligible model-list cache and request coalescing described below. WebSocket
upgrades receive HTTP 501.

### Retry classification

Retries are enabled for these cases before output starts.

- SSE error codes `server_is_overloaded`, `service_unavailable_error`,
  `queue_full`, and `flex_unavailable`
- HTTP 502, 503, and 504
- HTTP 429 with an explicit overload code
- Temporary network failures and timeouts before the first output event

Ordinary HTTP 500 and 501 responses, usage limits, turn limits, malformed
requests, and route limits without a valid route cooldown are passed through.
An upstream stream that breaks after output has started is reported as broken
and is never silently converted into a clean completion.

The relay does not wait for a multi-minute overload `Retry-After` by default.
`--respect-retry-after` enables that wait for retryable responses. Route-limit
429 responses with a valid hint always pause new model calls for the process.

## Command-line options

Run `node codex_retry_relay.mjs` with any of the options below. Values are
validated before the server starts. Invalid values exit with status 2.

| Option | Default | Description |
| --- | ---: | --- |
| `--port` | `8787` | Loopback listener port. |
| `--up` | `https://chatgpt.com/backend-api/codex` | Upstream HTTP or HTTPS base URL. |
| `--proxy` | direct | HTTP or HTTPS proxy. Credentials are accepted in the URL and stored in the local config when saved. |
| `--max` | `15` | Maximum sequential retry attempts per model call. |
| `--hold` | `240` s | Total pre-output budget including queue and route waits. |
| `--idle` | `300` s | Maximum silence after output starts. `0` disables it. |
| `--parallel` | `1` | Number of in-flight model attempts. Maximum `4`. |
| `--hedge-delay` | `0` ms | Delay before starting additional parallel attempts. |
| `--hedge-rpm` | `0` | With `--parallel 1`, allow one spare copy while fewer than this many model calls left in the last minute. `0` disables it. |
| `--hedge-after` | `1` | Refusals a call must collect before it may use a spare copy. |
| `--hedge-before` | `0` ms | With `--hedge-rpm` and `--parallel 1`, send one spare copy on the first attempt after this many ms without model output, before any refusal. `0` disables it. |
| `--prelude-idle` | `0` s | Abort and retry when no non-heartbeat SSE event arrives before output. `0` disables it. |
| `--rotate` | off | Opt in to the built-in model rotation list. The default keeps the requested model. |
| `--rotate-every` | `3` | Attempts between model rotations when rotation is enabled. |
| `--max-rpm` | `19` | Sliding 60-second limit for all `POST /responses` sends. `0` disables it. |
| `--headers-timeout` | `15` s | Time from an attempt start to upstream headers. `0` disables it. |
| `--attempt-timeout` | `30` s | Time from an attempt start to the first content event. `0` disables it. |
| `--prelude-events` | `32` | Maximum buffered pre-output SSE events. |
| `--prelude-bytes` | `131072` | Maximum buffered pre-output bytes. |
| `--body-limit` | `67108864` | Maximum inbound request body in bytes. |
| `--frame-limit` | `8388608` | Maximum diagnostic frame size. Larger frames are forwarded but omitted from parsing. |
| `--retry-burst` | `30` | Shared retry token capacity. Tokens refill at one per second. |
| `--respect-retry-after` | off | Honor retry hints for retryable overload responses. |
| `--models-ttl` | `180` s | Maximum model-list cache age. `0` disables caching and coalescing. |
| `--gzip-post` | off | Compress model request bodies at least 64 KiB when compression saves bytes. |
| `--suppress-models-etag` | off | Remove `x-models-etag` from successful `POST /responses` responses. This is an experiment. |

The default values are operational safeguards based on local observations. They
are not server quotas.

## Saved configuration

At startup the relay reads `relay.config.json` beside the script. The file is
ignored by Git because proxy URLs can contain credentials. The dashboard can
persist the live settings that are safe to change without changing the
listener or upstream URL.

Example configuration

```json
{
  "maxRpm": 19,
  "headersTimeout": 15,
  "attemptTimeout": 30,
  "modelsTtl": 180,
  "suppressModelsEtag": false,
  "gzipPost": false,
  "max": 15,
  "hold": 240,
  "idle": 300,
  "preludeIdle": 0,
  "parallel": 1,
  "hedgeDelay": 0,
  "hedgeRpm": 0,
  "hedgeAfter": 1,
  "hedgeBefore": 0,
  "rotate": false,
  "rotateEvery": 3,
  "respectRetryAfter": false,
  "retryBurst": 30,
  "proxy": null
}
```

Configuration updates are validated as a complete patch. A failed update leaves
the active settings unchanged. Use the dashboard reset action or delete the
file to return to command-line defaults.

Treat `relay.config.json` as a secret-bearing local file when a proxy URL has
user information. The relay masks credentials in logs and API responses, but
the saved file itself is plain text.

## Dashboard and local API

The dashboard is served at `/`. It uses these loopback-only endpoints.

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/_relay/health` | Process health and PID. This endpoint does not contact the upstream. |
| `GET` | `/_relay/stats?window=15m,1h,6h,24h,all` | Aggregated KPIs and recent telemetry. |
| `GET` | `/_relay/events?window=1h` | Live Server-Sent Events snapshots. |
| `GET` | `/_relay/config` | Active configuration with masked proxy details. |
| `POST` | `/_relay/config` | Apply a validated configuration patch. |
| `POST` | `/_relay/config/reset` | Remove the saved configuration and restore defaults. |
| `POST` | `/_relay/restart` | Ask the supervisor to restart the process. |

Mutating requests require `X-Relay-UI: 1`. When an `Origin` header is present,
it must be `localhost` or `127.0.0.1` on the relay port. This is a CSRF guard,
not an authentication system. Keep the listener on loopback unless you add an
external access-control layer.

## Telemetry and privacy

The relay writes `relay.log` and rotates it after approximately 2 MiB. Recent
archives are retained for local analysis. A request summary includes timings,
byte counts, status metadata, retry outcomes, cache labels, and selected safe
response headers. It does not include request text, response text, cookies, or
authorization values.

Useful fields include

- `request_id` and the first eight characters used to connect attempts to a
  request
- `attempts`, `retries`, `refused`, `cancelled_parallel`, and `won_attempt`
- `received_ms` and `closed_ms` record local request boundaries in Unix milliseconds.
- `cached_pct`, `bytes_delta`, and `since_success_ms` use completion usage and recent cache-group history.
- `previous_failure`, `previous_attempt`, `fast_streak`, and `retry_gap_ms` link retry decisions to actual dispatches.
- `hedges` and `won_by_hedge` on requests, and `hedge` on attempts, describe spare copies.
- `last_event`, `last_event_ms`, `heartbeats`, and `last_heartbeat_ms` show where an attempt went silent.
- `input_images` and `image_bytes` count images in the request. Image data is never logged.
- `first_sse_ms`, `first_event_ms`, `first_text_ms`, `queue_ms`, and `total_ms`
- `overload_ms`, `pause_ms`, `route_wait_ms`, and `retry_after_s`
- `req_bytes`, `response_bytes`, `input_bytes`, `tools_bytes`, `instructions_bytes`, and
  `input_items`
- `models_cache`, `cache_lookup`, `cache_stored`, and fixed `cache_reasons`
- `gzip_bytes` and `compress_ms` when request compression is enabled
- `input_tokens`, `cached_tokens`, `uncached_tokens`, `output_tokens`, and
  `reasoning_tokens` when the completed response reports usage

Fast SSE overloads (under two seconds from the first event) use delays of 2, 4, 6 and then 8 seconds with 10% jitter. Fast rejections of distinct requests within five seconds gate queued retries for up to 1.5 seconds. Fresh requests bypass this gate. Under contention a single turn on its third or later attempt can claim one of three slots. Terminal tails are drained for up to 180 ms after overload and 350 ms on disconnect after completion to allow connection reuse.

Telemetry is diagnostic evidence. A completed response confirms that the
client stream ended with `response.completed`, but it does not prove that an
upstream service will never retry work internally.

## Source layout

| File | Role |
| --- | --- |
| `codex_retry_relay.mjs` | HTTP server, retry engine, SSE parser, proxy transport, and request summaries. |
| `relay_policy.mjs` | Shared request queue, route cooldown, retry policy, and model-list cache. |
| `relay_ui.mjs` | In-memory telemetry, dashboard, stats API, configuration API, and live SSE snapshots. |
| `relay_analysis.mjs` | Pure analysis helpers for dispatch timing and overload observations. |
| `relay_status.mjs` | CLI report over current and rotated logs. |
| `probe_budget.mjs` | Optional local Codex CLI budget probe. |
| `start.cmd`, `stop.cmd`, `relay-hidden.vbs` | Windows process helpers. |
| `*.test.mjs` | Fake-upstream unit and behaviour tests. |

## Development

Install no packages. Run the full suite from the repository root.

```powershell
npm test
```

The test suite starts local fake upstreams and covers overload classification,
SSE framing, retries, cancellation, route limits, proxy tunnelling, model-list
cache rules, compression, telemetry, the dashboard, and configuration writes.
Tests do not contact `chatgpt.com`.

Check syntax without running the suite.

```powershell
npm run check
```

## Safety and limitations

- Retry decisions happen before model output. A network failure can occur after
  the upstream accepted the request, so a retry can consume additional server
  work.
- Parallel mode intentionally sends more upstream requests. Use it only when
  that trade-off is acceptable.
- The relay forwards authentication headers to the configured upstream. It is
  a local traffic component, not a credential vault.
- The model-list cache is bypassed for private, no-store, no-cache, cookie,
  unsupported `Vary`, invalid, and non-200 responses.
- The relay cannot change account quotas, context-window size, server routing,
  or model availability.
- The upstream service may change its event schema. Keep `--prelude-events`,
  `--prelude-bytes`, and retry budgets bounded when testing new event types.

For security reports, see [SECURITY.md](SECURITY.md). For operational details,
see [docs/OPERATIONS.md](docs/OPERATIONS.md) and
[docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## License

MIT. See [LICENSE](LICENSE).
