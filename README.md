# intentd-java

An experimental Java 25 port of [intentd](https://github.com/intent-hq/intentd), built as a
GraalVM native image. This is a **thin vertical slice**, not a drop-in replacement: it proves
that the daemon's transport, envelope and store layers port cleanly and compile to a small,
fast-starting native binary.

## What is ported

| Area | Status | Notes |
|---|---|---|
| UDS transport (§1.1) | Ported | Newline-delimited JSON-RPC, 40 MiB inbound cap → `-32600` + close, socket mode `0600`, stale-socket recovery, pipelined requests on virtual threads |
| Envelope (§3) | Ported | `jsonrpc`/`method`/`id` validation, notifications vs `id: null`, positional params → `{}`, no batch arrays, `-32010` on oversized responses |
| WSS listener (§1.1–1.3, §2.1–2.3, §4) | Ported | TLS with a self-signed EC P-256 cert (`ws-cert.pem`/`ws-key.pem`, 10 years, SANs for loopback + LAN IPv4, SHA-256 fingerprint), bearer token (header or `?token=`, constant-time, `INTENTD_AUTH_TOKEN` pin), origin allow-list, `/health`, port selection from 5181 with persistence, `INTENTD_TCP_PORT`, loopback always bound, 40 MiB cap → 1009, 30 s ping / 60 s pong reaping, 1001 on shutdown, `--insecure` plain `ws://` |
| Pairing and listener settings | Partial | `pairing.getInfo`, `server.pairingInfo`, `server.rotateToken` (UDS-only); `settings.list/get/update` for `server.wsApi.enabled`, `server.wsApi.port`, `server.bindAddress`, applied live |
| Errors (§9) | Partial | `-32600/-32601/-32602/-32603/-32700/-32001/-32005`; `-32602` always carries `data.code` (`not-found` / `invalid-params`) |
| `client.hello` (§5.17) | Partial | Mints/persists `clientId`, returns the `server` block. Advertises no capabilities |
| `system.status`, `system.shutdown` | Partial | Core fields plus `nativeImage`; shutdown is UDS-only |
| `workspace.create/get/list` | Minimal | Metadata only; no git worktree, repository, or agents |
| `note.list/get/create/update/delete` (§5.2) | Partial | Wire shape of `intent_core::model::Note`, `spec` alias, `rev` + `expectedVersion` → `-32005`, slim projection, line-numbered-content guard |
| SQLite store | Partial | Same table/column names as `intent-store/migrations/0001_init.sql` for the ported subset |

Not ported (the other ~95%): `/tunnel`, `/invite` and `/node/*` endpoints, principals and multiplayer credentials, the Tailcat tunnel, events and subscriptions,
agents and providers (ACP), PTY/terminals, git and source control, scripts and hooks,
note version history and three-way merge, `@@@task` conversion, tasks, comments, search,
MCP, voice, nodes and remote execution, the embedded JS runtime, and the sitter.

`protocolVersion` reports `18.1` (the envelope version this follows) with an empty
capability map and `server.implementation: "intentd-java"`. Clients that gate on methods
outside the table above will get `-32601`.

## Build

Requires GraalVM for JDK 25 (`native-image`) and Maven. We build with **Oracle GraalVM**
under the GraalVM Free Terms and Conditions (GFTC). The GFTC allows free redistribution of
native binaries as long as no fee is charged for any product or service that includes or uses
them. Intent is and stays free, so this holds. If that ever changes, rebuild with GraalVM
Community Edition; the code needs no changes.

```sh
export JAVA_HOME=/path/to/graalvm-jdk-25
mvn -Pnative package          # → target/intentd-java (native)
mvn package                   # → target/intentd-java-0.1.0-SNAPSHOT.jar (JVM)
```

Every build first runs `scripts/check-fmt.sh` (`jfmt --check`, the formatter behind `ja fmt`)
and fails if a Java source is not formatted. Run `ja fmt` to fix it. The check needs
`ja` on `PATH` (or `JFMT=/path/to/jfmt`); `-Dfmt.skip` bypasses it.

## Run

```sh
target/intentd-java serve                                   # ~/.local/share/intentd-java/intentd.sock
target/intentd-java call workspace.create '{"title":"Demo"}'
target/intentd-java call note.create '{"workspaceId":"demo","title":"Hi","content":"hello"}'
target/intentd-java call note.list '{"workspaceId":"demo","projection":"slim"}'
target/intentd-java call settings.update '{"changes":[{"path":"server.wsApi.enabled","value":true}]}'
target/intentd-java call server.pairingInfo                 # token, certFingerprint, port
target/intentd-java stop
```

Config lives in `<data-dir>/config.json` (intentd uses `config.toml`; key paths match) and the
token in `<data-dir>/secrets.json` (mode `0600`).

Use `--data-dir <dir>` or `INTENTD_JAVA_DATA_DIR` to isolate state. It never uses the real
intentd data directory or socket.

## Test

```sh
scripts/e2e.sh    # drives the native binary over UDS and WSS; writes target/e2e-report.md
```

## Layout

| Package | Rust counterpart |
|---|---|
| `transport` | `intent-transport` (listener, client) |
| `rpc` | `intent-transport` router + envelope |
| `json` | `serde_json` (reflection-free, so native-image needs no config) |
| `store` | `intent-store` |
| `service` | `intent-services` |
