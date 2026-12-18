# Configuration reference

The relay has three configuration layers.

1. Command-line arguments provide startup defaults.
2. `relay.config.json` applies saved values at startup.
3. The local dashboard can update the mutable policy values at runtime.

Later layers override earlier values. The listener port and upstream URL stay
startup-only. Restart the process after changing them.

## Runtime fields

The JSON property names below are the names used by the dashboard API and the
saved file.

| Property | Type | Range or form | Default |
| --- | --- | --- | ---: |
| `maxRpm` | integer | `0..10000` | `19` |
| `headersTimeout` | integer | `0..86400` seconds | `15` |
| `attemptTimeout` | integer | `0..86400` seconds | `30` |
| `modelsTtl` | integer | `0..3600` seconds | `180` |
| `suppressModelsEtag` | boolean | `true` or `false` | `false` |
| `gzipPost` | boolean | `true` or `false` | `false` |
| `max` | integer | `1..1000` attempts | `15` |
| `hold` | integer | `1..3600` seconds | `240` |
| `idle` | integer | `0..86400` seconds | `300` |
| `preludeIdle` | integer | `0..86400` seconds, `0` = off | `0` |
| `parallel` | integer | `1..4` attempts | `1` |
| `hedgeDelay` | integer | `0..60000` milliseconds | `0` |
| `hedgeRpm` | integer | `0..10000` sends per minute, `0` = off | `0` |
| `hedgeAfter` | integer | `0..100` refusals | `1` |
| `hedgeBefore` | integer | `0..60000` milliseconds; requires `hedgeRpm > 0` and `parallel = 1` | `0` |
| `rotate` | boolean | `true` or `false` | `false` |
| `rotateEvery` | integer | `1..100` attempts | `3` |
| `respectRetryAfter` | boolean | `true` or `false` | `false` |
| `retryBurst` | integer | `1..10000` tokens | `30` |
| `proxy` | string or null | HTTP or HTTPS proxy URL | `null` |

The API rejects invalid values as a single patch. It accepts `"__KEEP__"` for
`proxy` when a caller wants to update other fields without changing the current
proxy.

`preludeIdle` retries a pre-output stream when no non-heartbeat SSE event
arrives for the configured number of seconds; heartbeats (`: keep-alive`,
`keepalive`) do not reset that timer. `hedgeBefore` only applies to the first
attempt while no refusal has been observed yet. If `hedgeBefore > 0` is
configured while `hedgeRpm` is `0` or `parallel > 1`, the relay logs a warning
and ignores speculative hedging.

## Startup-only fields

These values are available in `GET /_relay/config` for visibility.

| CLI option | Default | Restart required |
| --- | --- | --- |
| `--port` | `8787` | Yes |
| `--up` | `https://chatgpt.com/backend-api/codex` | Yes |
| `--body-limit` | `67108864` | Yes |
| `--frame-limit` | `8388608` | Yes |
| `--prelude-events` | `32` | Yes |
| `--prelude-bytes` | `131072` | Yes |

## Safe persistence

The relay writes the configuration through a temporary file and an atomic
rename. A malformed file is ignored with a log entry and the process still
starts with command-line defaults. The local file is excluded by `.gitignore`.

Proxy credentials are stored in plain text when included in a proxy URL. Use a
proxy without inline credentials or protect the local directory when that is a
concern. The API and logs expose only a masked proxy URL and a boolean that
indicates whether credentials exist.

## Configuration API examples

Read the active values.

```powershell
curl.exe --noproxy 127.0.0.1 http://127.0.0.1:8787/_relay/config
```

Apply a patch from a local script. The header and loopback origin are required.

```powershell
curl.exe --noproxy 127.0.0.1 -H "X-Relay-UI: 1" -H "Origin: http://127.0.0.1:8787" -H "Content-Type: application/json" -d '{"maxRpm":15,"parallel":1,"gzipPost":true}' http://127.0.0.1:8787/_relay/config
```

Reset saved values.

```powershell
curl.exe --noproxy 127.0.0.1 -X POST -H "X-Relay-UI: 1" -H "Origin: http://127.0.0.1:8787" http://127.0.0.1:8787/_relay/config/reset
```

## Operational guidance

- Keep `parallel` at `1` while measuring the effect of retries.
- Treat `maxRpm` as a local safety limit, not a documented upstream quota.
- Keep `modelsTtl` at `0` if the upstream sends private or cookie-bearing model
  responses that should never be reused.
- Enable `suppressModelsEtag` only for a controlled experiment. It changes the
  response header contract seen by the client.
- Do not store `relay.config.json` in a backup or public artifact when it has a
  credential-bearing proxy URL.
