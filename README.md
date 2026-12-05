# intentd-java

An experimental Java 25 port of [intentd](https://github.com/intent-hq/intentd), built as a
GraalVM native image. It ports intentd at `038f9949d` (0.11.344) and serves the desktop app
over the same JSON-RPC protocol; see "Not ported" for the gaps.

## Not ported

The port covers the request methods of intentd at `038f9949d` (0.11.344) except these:

- **Native review** (PROTOCOL change-tracking, "Native review preparation and receipts" and
  "Commit companion preparation"): the qualified branch of `accept-changes.prepare` /
  `accept-changes.execute` (requests that carry `review`), `accept-changes.reconcile`,
  `accept-changes.release`, the private `accept-changes.retired` feed, and the
  `nativeReview` / `nativeReviewCompanion` capabilities, which are not advertised. GitLab
  merge requests through native review are therefore unavailable. The app's native review
  is an opt-in preference (off by default); without it the app uses the ordinary
  `accept-changes.*` commit, push and pull request flow, which is ported.
- **Local Whisper**: the daemon behaves as a build without the engine (the `whisper`
  provider and `voice.whisperModels.*` answer "built without local Whisper"; `localWhisper`
  is not advertised).
- **Not in scope**: the Postgres store and orchestrator replicas, node mode, the
  `intentd-sitter` supervisor, and Windows.

The data directory is not compatible with intentd's: intentd refuses a Java database (it
has no `_sqlx_migrations` record), and Java transfers name version `0.1.0`, which intentd
refuses on import.

## What is ported

The table below records the early slices and is out of date; most areas it lists as
partial or not ported are now ported.

| Area | Status | Notes |
|---|---|---|
| UDS transport (§1.1) | Ported | Newline-delimited JSON-RPC, 40 MiB inbound cap → `-32600` + close, socket mode `0600`, stale-socket recovery, pipelined requests on virtual threads |
| Envelope (§3) | Ported | `jsonrpc`/`method`/`id` validation, notifications vs `id: null`, positional params → `{}`, no batch arrays, `-32010` on oversized responses |
| WSS listener (§1.1–1.3, §2.1–2.3, §4) | Ported | TLS with a self-signed EC P-256 cert (`ws-cert.pem`/`ws-key.pem`, 10 years, SANs for loopback + LAN IPv4, SHA-256 fingerprint), bearer token (header or `?token=`, constant-time, `INTENTD_AUTH_TOKEN` pin), origin allow-list, `/health`, port selection from 5181 with persistence, `INTENTD_TCP_PORT`, loopback always bound, 40 MiB cap → 1009, 30 s ping / 60 s pong reaping, 1001 on shutdown, `--insecure` plain `ws://` |
| Pairing and settings (§5.12) | Ported | `pairing.getInfo`, `server.pairingInfo`, `server.rotateToken` (UDS-only). `settings.list/get/update/reset` over intentd's 133-entry catalog (verified verbatim against the pinned source; memory bounds computed from this host): the 116 TOML-backed keys in `config.toml` (edited in place like toml_edit, comments kept; pins such as `INTENTD_TCP_PORT` report `origin: "flag"`), secrets in `.secrets.json` (redacted), the rest in SQLite; type / enum / range / whole-day / bare-model validation with intentd's messages; retired paths ignored; one revision bump and `settings:changed` per effective update. Older `config.json` / `secrets.json` are migrated. Listener keys apply live. Not ported: typed-schema checks beyond the definition, forge-token sibling secrets, provider-profile checks |
| Errors (§9) | Partial | `-32600/-32601/-32602/-32603/-32700/-32001/-32005`; `-32602` always carries `data.code` (`not-found` / `invalid-params`) |
| `client.hello` (§5.17) | Partial | Mints/persists `clientId`, returns the `server` block. Advertises no capabilities |
| `system.status`, `system.shutdown` | Partial | Core fields plus `nativeImage`; shutdown is UDS-only |
| Workspaces (§5.1) | Partial | intentd's full workspace row (schema 10) and `Workspace` wire shape. `workspace.get` (derived `activity`, `lastActivity`, `taskStats`, `agentSummary`, `displayStatus`, `pendingDeleteAt`; the virtual Chief workspace), paged `workspace.list` (keyset `nextToken`, `includeArchived` / `includeRetired`, slim rows), `workspace.update` (intentd's normalisation, double-option clears, label rules, lifecycle delegation, `workspace:updated { changes }`), `archive` / `unarchive`, `markSeen` / `dismissAttention` (`workspace:attention-changed`), `delete` (with `undoDelayMs` up to 60 s) and `cancelDelete`. `workspace.create` makes a row without a repository. Not ported yet: git worktrees and plain folders on create, retire / restore, agents and scripts in the lifecycle, multiplayer membership |
| `note.list/get/create/update/delete` (§5.2) | Partial | Wire shape of `intent_core::model::Note`; UUIDv4 note ids, unique per workspace, and the spec note's literal id `spec` (schema 3 renames older specs); `rev` + `expectedVersion` → `-32005`; slim projection; line-numbered-content guard; `note.create` `idempotencyKey` replays (workspace-scoped); an unknown `parentId` is accepted and deleting a parent clears its children's `parentId`, as in intentd |
| `note.updateMetadata`, `note.listTasks` (§5.2) | Partial | `updateMetadata`: title / tags (`opt_tags`: array or comma string), no version, `rev` bump, the spec title is `skipped`. `listTasks`: checkbox rows (`- [ ]`, `* [x]`, `[/]`), task links and agent comments as intentd parses them, paged by line (1,000 / max 2,000) with a row too big for the budget split by `textOffset`. A linked row mirrors its task note's `dependsOn` / `conflictsWith` / `unmetDependsOn` |
| Note assets (§5.2) | Ported | `note.saveAsset` (supported MIME types, `data:` URL prefix, the `base64` crate's strict decoding and messages, `<base36 millis>-<hash8><ext>` ids with intentd's `DefaultHasher`, `<id>.meta.json` sidecar), `note.readAsset` (`maxBytes` → `truncated` / `totalBytes`), `note.readAssetChunk` (16 MiB window). Unlike intentd, an asset id cannot leave its workspace's assets folder |
| Line attribution (§5.2.1) | Ported | `note.lineAttribution.load` (bounded by `startLine` / `maxLines` and the read budget, `null` before the first run) and `computeNow`; every content write schedules a 5 s debounced recompute (`INTENTD_LINE_ATTRIBUTION_DEBOUNCE_MS` overrides it) that stores `note_line_attribution` and emits `line-attribution:updated`. intentd's `attribute_lines` over the proven Myers port; a temporary oracle matched Rust on 4,000 random histories |
| `note.subscribe` / `note.unsubscribe` (§6.9) | Ported | Snapshot+delta channel: ack, seq-0 snapshot = the first `note.list` page (`limit`, `projection`, `maxContentBytes`, `nextToken`), then `subscription.push` deltas per note event with a fresh read (`added` / `updated` / `removedIds`). Shares the `ws-sub-<n>` ids and registry with `events.subscribe`, so `events.unsubscribe` removes it too |
| Tasks: model, reads, status and relations (§5.4) | Partial | `metadata.task` in intentd's `TaskMetadata` form, with the computed `unmetDependsOn` on note reads; `task.list` (stats over the spec's linked children, `specLinked`, paged with `limit` / `nextToken`), `task.get`, `task.getMyTask`, `task.markAsTask`, `task.setRelations` (self / non-task / cycle / tree checks), `task.updateNoteStatus`, `task.createPrerequisite`; `task:created`, `task:status-changed`, `task:ready-tasks-changed` (intentd's ready set), dependent re-announcements and linked-checkbox materialization. The spec seed is pinned and announced, and `note.list` re-seeds a missing spec. Checkbox writes `task.updateStatus` / `task.update` (a linked line redirects to its task, edge whitespace kept). `@@@task` blocks (`key=` / `dependsOn=` / `conflictsWith=` / `effort=` headers, warnings, title reuse, relation seeding) are converted by `task.convertBlocks` and after every content write (`note.create/update/setContent/add/edit/editLines`). Fixed intentd bugs: fixed-width timestamps, so text order is time order (schema 5 rewrites stored ones); `task.updateNoteStatus` returns the new `rev`; tasks under a plain note (such as the spec) can be ready; a same-status `task.markAsTask` keeps the metadata; a created note's `note:created` comes before its conversion events. `task.subscribe` / `unsubscribe`: note-shaped task rows with `specLinked`, the first 200 in the snapshot, and intentd's stateful delta mapper (spec edits re-send exactly the flipped tasks). Not ported yet: agent-tied task methods, the workspace `displayStatus` recompute |
| `note.add/edit/editLines` (§5.2) | Partial | intentd's `apply_add` (`end`, `start`, `after:HEADING`, optional heading), `apply_edit` (first exact match) and `apply_edit_lines` (1-based inclusive, loose integers), with their results and messages; edge-trimmed, user-authored version, `note:updated`. `note.edit` falls back to matching `old` in the text without comment-anchor markers and carries the markers into the replacement |
| Note version history (§5.2) | Ported | `note.listVersions` (bare array) / `getVersion` / `restoreVersion`: one full snapshot per content write (create, content update, restore, the spec at workspace creation) in `note_version` with the note's `rev`, newest 50 kept, system author, cascade on delete. Notes from before this schema start their history at the next content write |
| Truncated and bounded note reads (§5.2) | Partial | `noteTruncatedRead: 1` and `boundedReads: 1` in `client.hello`. `note.get` takes `maxContentBytes` (the protocol cut rule) and is cut to the 480,000-byte read budget, with `contentTruncated` / `contentBytes` / `contentOffset` / `nextContentOffset`; `contentOffset` reads on. `note.list` is paged (`limit` 200 / max 500, `nextToken` keyset cursor, byte budget, a cut first row). `baseContentBytes` on `note.setContent` and `note.update`, and `content-base-required` for whole-content writes to a note whose default read is cut. `boundedReads` covers the ported reads only; `note.subscribe` is not ported |
| `note.setContent` (§5.2) | Partial | A stale `expectedVersion` three-way-merges the write onto the current text from the snapshot at that rev (conflicts keep current then incoming text; broken checkbox markers are repaired); no snapshot → the write lands as sent; a future rev → `-32005`. Reduction guard with `confirmReplacement`, quote and `"key": value` unwrapping, truncated/blank refusal, `baseContentBytes` check. The `merge` package ports intentd's `note_merge.rs` and the Myers diff of `similar` 3.2.1 (preflight, heuristics, compaction); a one-time differential test proved them identical to Rust on 60,000 random cases, with mutations to show every part was reached (evidence in the commit message that added it). Comment anchors are re-anchored on every content write (recovered from stored context, else the comment is orphaned). Not ported: the `baseContentBytes` requirement for notes over the read budget |
| Note primitives (§5.2) | Partial | `primitive.addReference` / `addCli` / `addPatch`: intentd's block JSON, pretty-printed in a `ws-block:<type>` fence and appended like `note.add`. Not ported: `primitive.addAgentAction` (needs agents) |
| Comments (§5.3, §6.9) | Ported | `comment.add` (exact search, then intentd's plaintext projection and stale-context rescue; `<!--anchor:<id>:start/end-->` markers in the note; phantom-marker scrub; `commentId`; `idempotencyKey`), `comment.list` (filters, `includeComments`, paged in activity rounds), `comment.getThread`, `comment.respond`, `comment.resolveThread`, `comment.delete`, `comment.subscribe` / `unsubscribe`; `comment:added/deleted/resolved`. A one-time differential test proved the anchor code identical to Rust on 123,000 random cases, with 19 of 19 mutations caught. Unlike intentd, `getThread` / `resolveThread` read only the caller's workspace, and the channel re-reads a thread on `comment:resolved` |
| Search (§5.15) | Partial | `search.notes`: intentd's `note_fts` index (FTS5 porter unicode61, trigger-maintained), bm25 ranking (title 5, content 1, tags 2; preferred workspace −1, archived workspace +1), the last token also as a prefix, previews, keyset `nextToken` that re-anchors on its last hits, 480,000-byte page budget. `search.events` (inline up to 25, else streamed `search:result` / `search:done`) and `search.cancel`. A one-time differential test proved the query and preview helpers identical to Rust on 150,000 cases, with 9 of 9 mutations caught. Unlike intentd, streamed search events are not stored. Not ported: `search.codebase` / `fileNames` / `inFiles` (need worktrees), `search.messages` (needs agents) |
| Durable event log (§5.10) | Partial | Every event except `line-attribution:updated` is stored in `event` (intentd's table) before delivery. `event.query` (`eventType` exact / `prefix:*` / `*`, `actorType`, `actorId`, `path`, `minutesAgo`, `limit` 50 / max 500; `paginate` / `nextToken` offset pages of 50 / max 200), `event.workspaceSummary`, `event.agentActivity`. Unlike intentd, `lastActive` is an agent's newest event. Not ported: the 480,000-byte row trimming, retention sweeps, collaborator narrowing |
| Events (§6.1–6.5) | Partial | `events.subscribe` / `events.unsubscribe` with exact and `prefix:*` filters, `workspaceId` scope, `replaceGroup`, `ws-sub-<n>` ids, per-connection lifetime, reply before the first event. Emits `workspace:created` and `note:created/updated/deleted` with intentd's payloads, UUIDv7 ids and the system actor, on both transports. Live delivery is in memory: no replay, no `lossRecovery` (ignored, as on a server without `eventStreamRecovery`); a subscriber more than 4096 events behind loses events |
| SQLite store | Partial | Same table/column names as `intent-store/migrations/0001_init.sql` for the ported subset |

`client.hello` reports `protocolVersion` `18.1`, `server.implementation: "intentd-java"` and
intentd's capability map for the ported features (65 flags), without `nativeReview`,
`nativeReviewCompanion` and `localWhisper`.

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
scripts/e2e.sh    # drives the native binary over UDS and WSS (eventprobe.py, wsprobe.py); writes target/e2e-report.md
```

## Layout

| Package | Rust counterpart |
|---|---|
| `transport` | `intent-transport` (listener, client) |
| `rpc` | `intent-transport` router + envelope |
| `json` | `serde_json` (reflection-free, so native-image needs no config) |
| `event` | `intent-services` event bus + `intent-transport` `events.*` fast path |
| `store` | `intent-store` |
| `service` | `intent-services` |
