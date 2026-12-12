# Security policy

## Scope

The relay listens on loopback by default and forwards client authentication
headers to the configured upstream. Treat the machine running it as trusted.
The dashboard is a local administration surface. It is not designed to be
exposed to a network.

The relay deliberately avoids writing authorization values, cookies, request
text, or response text to telemetry. A saved proxy URL can still contain
credentials, so protect relay.config.json and local log archives.

## Reporting a vulnerability

Please do not publish credentials or a working exploit in a public issue. Open
a private GitHub security advisory for this repository when available. Include
the affected commit, a minimal reproduction that uses a fake upstream, and the
impact. Redact tokens, cookies, request bodies, and personal data.

If private reporting is unavailable, open an issue that contains only a short
summary and ask for a private contact channel.

## Safe testing

The automated tests use local fake servers and do not contact the Codex
service. Keep experimental probes and raw observations outside the repository.
