# intentd-java

An experimental Java 25 port of [intentd](https://github.com/intent-hq/intentd), built as a
GraalVM native image. It ports intentd at `038f9949d` (0.11.344) and serves the desktop app
over the same JSON-RPC protocol; see "Not ported" for the gaps.

## Not ported

The port covers the request methods of intentd at `038f9949d` (0.11.344) except these:

- **Local Whisper**: the daemon behaves as a build without the engine (the `whisper`
  provider and `voice.whisperModels.*` answer "built without local Whisper"; `localWhisper`
  is not advertised).
- **Not in scope**: the Postgres store and orchestrator replicas, node mode, the
  `intentd-sitter` supervisor, and Windows.

The database is shared with intentd 0.11.370+ (see "Database"), and workspace transfers move
between the two daemons in both directions (archives name intentd `0.11.357`).
Upstream catch-up state (tracked commit, ported PRs, and remaining PRs) is recorded in
`UPSTREAM_SYNC.json`.

## What is ported

Every request method of the baseline is served.
"Ported" means the methods, events and stored data follow intentd; the notes list known
behavior differences. The full comparison is kept in the workspace's "Rust vs Java intentd:
differences" report.

| Area | Status | Notes |
|---|---|---|
| Transports | Ported | Unix socket and WSS (`/ws`) with TLS, bearer tokens, origin checks, heartbeats and size caps; `/health`, `/tunnel` port forwarding, `/invite` and `/node/*`; the Tailcat sidecar for relayed access; guest connection caps; token rotation closes old connections |
| Envelope, errors and `client.hello` | Ported | JSON-RPC 2.0 envelope, intentd's error codes and `data.code` values, method access by role (owner, member, guest, agent); 67 capability flags (not `localWhisper`) |
| Store | Ported | SQLite with intentd's own migrations, so intentd opens a Java database and Java opens intentd's (see "Database"); WAL bounds and checkpoints, message and note full-text search |
| Settings, secrets and pairing | Ported | intentd's settings catalog in `config.toml`, secrets in `.secrets.json`, live listener changes, pairing and invitations. TOML values are checked for type, enum and range only, not by the full typed schema |
| Workspaces | Ported | Create (git worktrees, plain folders, remote homes), the lifecycle (archive, retire, restore, delete with undo), membership summaries, setup and archive scripts, disk usage, local changes, repository context and selection, transfer (`workspace.export.*` / `workspace.import.*`). Repository context and selection settle at once (never pending) |
| Notes, tasks and comments | Ported | Versions, three-way merge, bounded reads, primitives, `@@@task` conversion, relations, readiness, comment threads and re-anchoring, subscriptions |
| Agents | Ported | ACP sessions for every provider, queues, steering, goals, delegation and completion watches (with the monitoring-idle advisory), hooks, restart and wake recovery, quota failover, process slots and the memory budget, change attribution, per-agent temp folders, poisoned-session handling. `agent.wakeOrCreate` moves a poisoned assignee's queue to the new agent |
| Providers and models | Ported | Provider catalog, discovery, sign-in checks, profiles, model catalogs (including the Hugging Face Unsloth catalog), npx adapter preparation. Auggie is not probed for sign-in; one-shot completions have no quota failover or web tools |
| Unsloth | Ported | Managed model servers per model, memory budget and eviction, idle stop, the switch confirmation, `unsloth.status` / `unsloth.stop` |
| Scripts, terminals and processes | Ported | Saved scripts and monitors, PTY terminals, `host.exec`, workload memory containment (cgroup v2 or `oom_score_adj`) |
| Git and source control | Ported | Git through the `git` CLI (no libgit2), roots, commits, diffs, file tracking, the ordinary `accept-changes.*` flow, native review for GitLab merge requests (the `review` branch of `accept-changes.prepare` / `execute`, `reconcile`, `release`, the private `accept-changes.retired` feed and the commit companion), GitHub (PRs, reviews, checks, monitors, overlaps) and GitLab (checkout, reads). PR monitors poll on the hourly request budget and the remaining forge quota, share a PR cache with `ws.pr.snapshot`, pause on a forge rate limit, and hand off between parent and sub-agent; PR discovery is not cached |
| Remote machines and cloud | Ported | The node protocol through version 23, remote agents, workspace homes, checkout transfer, warm checkouts, E2B, Vercel, Northflank and Agent37. Probe links close when done; machine PTYs do not resend unacknowledged output |
| Collaboration and clients | Ported | Principals, sharing, invitations, presence, discussions, client registry, browser tabs and desktop control, push notifications. Guest counts are read live; only GitHub identities work for invites |
| Integrations | Ported | MCP servers and plugins, skills, specialists, rules, Linear, Sentry, voice (OpenAI and fal.ai; local Whisper is not available), Intent Apps, storage cleanup, metrics and stats |
| Events | Ported | Durable event log, subscriptions with recovery, retention, file events from inotify (renames included; the JDK watch service is the fallback off Linux). Skill and specialist folders are checked every 2 s instead of watched |

`client.hello` reports `protocolVersion` `18.1`, `server.implementation: "intentd-java"` and
intentd's capability map for the ported features (67 flags), without `localWhisper`.

## Build

Requires GraalVM for JDK 25 (`native-image`) and Maven. We build with **Oracle GraalVM**
under the GraalVM Free Terms and Conditions (GFTC). The GFTC allows free redistribution of
native binaries as long as no fee is charged for any product or service that includes or uses
them. Intent is and stays free, so this holds. If that ever changes, rebuild with GraalVM
Community Edition; the code needs no changes.

```sh
export JAVA_HOME=/path/to/graalvm-jdk-25
mvn -Pnative package          # → target/intentd-java (native)
mvn -Pportable package        # → target/intentd-java-portable + target/intentd-java-portable.cmd
mvn package                   # → target/intentd-java-0.1.0-SNAPSHOT.jar (JVM)
```

`target/intentd-java-portable` is a single POSIX executable (`#!/bin/sh`, Linux glibc/musl and macOS, `x64`/`aarch64`). `target/intentd-java-portable.cmd` is a Windows/Unix polyglot executable that runs natively on Windows (`cmd.exe` + PowerShell on first run) as well as under POSIX shells. On first run either launcher downloads and caches an Adoptium Temurin 25 JRE (verified by SHA-256), then runs itself via `java -jar`. Override with `INTENTD_JAVA_BIN`, `INTENTD_JAVA_CACHE_DIR`, `INTENTD_JVM_DOWNLOAD_URL`, `INTENTD_JVM_SHA256`, or `INTENTD_JVM_OPTS`. To bundle extra QuickJS native libraries into the JAR, place `libintentjs-<os>-<arch>.{so,dylib}` files in `native/prebuilt/` (automated by `.github/workflows/portable.yml`).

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

Config lives in `<data-dir>/config.toml` (intentd's file and key paths) and secrets, including
the owner token, in `<data-dir>/.secrets.json` (mode `0600`). Older `config.json` /
`secrets.json` files are migrated.

Use `--data-dir <dir>` or `INTENTD_JAVA_DATA_DIR` to isolate state. It never uses the real
intentd data directory or socket.

## Database

The store is `<data-dir>/intentd.db`. Java runs intentd's own SQLite migrations, bundled
from intentd 0.11.370+ in `src/main/resources/dev/intentapp/intentd/store/migrations/`
(`SOURCE` names the release). They are recorded in `_sqlx_migrations` exactly as intentd's
sqlx records them (version, description, SHA-384 checksum), so the file opens in both
daemons:

- intentd 0.11.357 or newer opens a database Java made. An older intentd refuses it, because
  it does not know the newest migration.
- Java opens a database made by intentd 0.11.357 or older. It refuses a newer one (an unknown
  applied migration), a failed migration and a changed checksum, as intentd does.
- Java keeps every piece of data where intentd keeps it, so each daemon sees the other's
  data: repository selections in `repository_selection_state`, cloud machine entries in
  `cloud_machine_provider`, desktop control state under the `desktop.v1/` keys of
  `settings`, the GitLab child-git choice as the `sourceControl.gitlab.childGitPolicy`
  secret, machine leases in `execution_node` / `node_lease`, and a remote agent's placement
  in its session's `metadata.remotePlacement` (with a `remote_agent` row under a live lease).
- Per-agent provider stderr goes to `agent-logs/<agent-id>/<YYYY-MM-DD>.log` (7 days), and
  the retired note paging tables are dropped, as in intentd.
- Both daemons take the same OS locks (`flock` on `intentd.lock` and `intentd.db.daemon.lock`)
  and write `intentd.pid`, so neither starts on a data directory or database the other holds.
- A database made by an older intentd-java (its own `schema_migrations` table) is converted
  once on the first start: the rows are copied into a new file with intentd's schema, and the
  old file is kept as `intentd.db.java-legacy`. Data that earlier builds kept in their own
  tables or columns moves into intentd's places at the same time.

To move to a newer intentd release, copy its `crates/intent-store/migrations/*.sql` into the
resources folder, update `index.txt` and `SOURCE`, and run the e2e suite.


## Test

```sh
scripts/e2e.sh    # builds nothing; drives target/intentd-java and writes target/e2e-report.md
E2E_KEEP_GOING=1 scripts/e2e.sh   # run every check, report all failures
```

The suite runs about 1,700 checks through about 250 Python probes in `scripts/`. Probes
talk JSON-RPC over the Unix socket or WSS, use `scripts/mock-acp-agent.mjs` instead of real
provider CLIs, loopback stubs instead of GitHub, GitLab, Linear, Sentry, Hugging Face and
the cloud providers, and pairs of daemons for remote machines. It does not drive the
desktop app.

Probes that read the database need a Python whose SQLite is 3.38 or newer (intentd's schema
uses the `->>` operator), and the push relay probe needs the `cryptography` module. When the
system `python3` is older, the suite uses `E2E_PYTHON` or else `uv python find 3.12`, for
example:

```sh
uv venv -p 3.12 ~/.cache/e2e-python && VIRTUAL_ENV=~/.cache/e2e-python uv pip install cryptography
E2E_PYTHON=~/.cache/e2e-python/bin/python3 scripts/e2e.sh
```

## Layout

| Package | Rust counterpart |
|---|---|
| `transport` | `intent-transport` (listener, client) |
| `rpc` | `intent-transport` router + envelope |
| `json` | `serde_json` (reflection-free, so native-image needs no config) |
| `event` | `intent-services` event bus + `intent-transport` `events.*` fast path |
| `store` | `intent-store` |
| `service` | `intent-services` and the feature crates (`intent-svc-*`, `intent-acp`, `intent-providers`, `intent-git`, `intent-node-link`, …) |
| `config` | `intent-core` config and settings file |
| `tls` | `intent-transport` certificate and fingerprint |
| `pty` | `intent-pty` |
| `mcp` | `intent-acp` workspace MCP server and `mcp-bridge` |
| `js` | `intent-js` (agent `workspace_api` code) |
| `merge` | `note_merge.rs` and the `similar` diff |
