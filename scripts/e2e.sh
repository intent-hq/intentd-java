#!/usr/bin/env bash
# End-to-end check of the native binary over its Unix socket and WSS listener.
# Writes a transcript to target/e2e-report.md and exits nonzero on the first failed check.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
bin="${BIN:-$root/target/intentd-java}"
report="$root/target/e2e-report.md"
data="$(mktemp -d)"
sock="$data/intentd.sock"
pass=0
export INTENTD_HEARTBEAT_INTERVAL_MS=300 INTENTD_HEARTBEAT_TIMEOUT_MS=1000

[[ -x "$bin" ]] || { echo "missing native binary: $bin (run: mvn -Pnative package)" >&2; exit 2; }

cleanup() {
  "$bin" --data-dir "$data" stop >/dev/null 2>&1 || true
  [[ -n "${daemon:-}" ]] && wait "$daemon" 2>/dev/null || true
  rm -rf "$data"
}
trap cleanup EXIT

{
  echo "# intentd-java E2E report"
  echo
  echo "- Date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "- Binary: \`$bin\` ($(file -b "$bin" | cut -d, -f1-2))"
  echo "- Version: $("$bin" version)"
  echo
  echo "| Check | Result | Evidence |"
  echo "|---|---|---|"
} >"$report"

check() {
  local name="$1" expect="$2" actual="$3"
  local evidence
  evidence="$(printf '%s' "$actual" | head -c 160 | tr '\n|' ' /')"
  if [[ "$actual" == *"$expect"* ]]; then
    echo "| $name | pass | \`$evidence\` |" >>"$report"
    pass=$((pass + 1))
  else
    echo "| $name | **FAIL** (wanted \`$expect\`) | \`$evidence\` |" >>"$report"
    echo "FAIL: $name: wanted '$expect' in: $actual" >&2
    exit 1
  fi
}

call() { "$bin" --data-dir "$data" call "$@" 2>&1 || true; }

raw() {
  python3 -I - "$sock" "$1" <<'PY'
import socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sys.argv[1])
s.sendall(sys.argv[2].encode() + b"\n")
s.settimeout(1.0)
try:
    print(s.recv(65536).decode().strip())
except socket.timeout:
    print("<no response>")
PY
}

start_ns=$(date +%s%N)
"$bin" --data-dir "$data" serve 2>"$data/daemon.log" &
daemon=$!
for _ in $(seq 1 100); do [[ -S "$sock" ]] && break; sleep 0.02; done
ready_ms=$(( ($(date +%s%N) - start_ns) / 1000000 ))
check "socket ready (${ready_ms} ms after launch)" "" "$(ls "$sock")"

check "client.hello mints a clientId" '"clientId":"cli-' "$(call client.hello '{"name":"e2e"}')"
check "client.hello keeps a given clientId" '"clientId":"cli-fixed"' "$(call client.hello '{"clientId":"cli-fixed"}')"
check "system.status runs as native image" '"nativeImage":true' "$(call system.status)"

ws="$(call workspace.create '{"title":"Java Port"}')"
check "workspace.create slugs the id" '"id":"java-port"' "$ws"
check "workspace.create avoids id collisions" '"id":"java-port-2"' "$(call workspace.create '{"title":"Java Port"}')"
check "workspace.list returns both" '"java-port-2"' "$(call workspace.list)"

check "spec note exists for a new workspace" '"isDefault":true' "$(call note.get '{"workspaceId":"java-port","noteId":"spec"}')"

created="$(call note.create '{"workspaceId":"java-port","title":"Plan","content":"hello","tags":["a"]}')"
check "note.create returns note and conversion fields" '"convertedCount":0' "$created"
note_id="$(printf '%s' "$created" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["note"]["id"])')"

check "note.update bumps rev" '"rev":1' "$(call note.update "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\",\"content\":\"hello world\",\"expectedVersion\":0}")"
check "note.update with stale expectedVersion is -32005" '"code":-32005' "$(call note.update "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\",\"content\":\"x\",\"expectedVersion\":0}")"
check "note.update rejects line-numbered content" 'line-numbered' "$(call note.update "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\",\"content\":\"   1 | a\\n   2 | b\"}")"
check "note.update accepts a GFM table" '"rev":2' "$(call note.update "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\",\"content\":\"1 | Alice\\n2 | Bob\"}")"
check "note.list slim has contentPreview" '"contentPreview"' "$(call note.list '{"workspaceId":"java-port","projection":"slim"}')"
check "note.list on a missing workspace is not-found" '"code":"not-found"' "$(call note.list '{"workspaceId":"nope"}')"
check "note.get missing noteId is invalid-params" '"code":"invalid-params"' "$(call note.get '{"workspaceId":"java-port"}')"
check "note.delete removes the note" '"deleted":true' "$(call note.delete "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\"}")"
check "note.get after delete is not-found" '"code":"not-found"' "$(call note.get "{\"workspaceId\":\"java-port\",\"noteId\":\"$note_id\"}")"
check "spec note cannot be deleted" 'cannot be deleted' "$(call note.delete '{"workspaceId":"java-port","noteId":"spec"}')"

# ---- Note version history (§5.2) ----
nv() { printf '{"workspaceId":"java-port","noteId":"%s"%s}' "$1" "${2:+,$2}"; }
vid="$(call note.create '{"workspaceId":"java-port","title":"History","content":"one"}' | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["note"]["id"])')"
check "note.create records version 1 as a bare array" '[{"type":"snapshot","v":1,"date":"' "$(call note.listVersions "$(nv "$vid")")"
check "versions carry the system author and contentLength" '"author":{"id":"system","name":"intentd","type":"system"},"title":"History","contentLength":3}' \
  "$(call note.listVersions "$(nv "$vid")")"
call note.update "$(nv "$vid" '"content":"two words"')" >/dev/null
call note.update "$(nv "$vid" '"title":"Renamed"')" >/dev/null
versions="$(call note.listVersions "$(nv "$vid")")"
check "a content update adds version 2" '"v":2,' "$versions"
check "a title-only update adds no version" 'ok' "$([[ "$versions" != *'"v":3'* ]] && echo ok)"
check "note.getVersion returns the snapshot content" '"v":1,"date":"' "$(call note.getVersion "$(nv "$vid" '"v":1')")"
check "note.getVersion content is the old text" '"title":"History","content":"one"}' "$(call note.getVersion "$(nv "$vid" '"v":1')")"
check "a missing version is not-found" '"code":"not-found"' "$(call note.getVersion "$(nv "$vid" '"v":99')")"
check "a string v is invalid-params" 'Missing required parameter: v' "$(call note.getVersion "$(nv "$vid" '"v":"1"')")"
check "a non-integer v (1.0) is invalid-params" 'Missing required parameter: v' "$(call note.getVersion "$(nv "$vid" '"v":1.0')")"
restored="$(call note.restoreVersion "$(nv "$vid" '"v":1')")"
check "note.restoreVersion reports restoredFrom and the new v" '"ok":true,"noteId":"'"$vid"'","restoredFrom":1,"v":3,' "$restored"
check "restore resets title and content and bumps rev" '"title":"History","content":"one"' "$restored"
check "restore bumps rev" '"rev":3' "$restored"
check "restore appends version 3 with the restored state" '"v":3,"date":"' "$(call note.listVersions "$(nv "$vid")")"
check "restoreVersion of a missing version is not-found and writes nothing" '"rev":3' \
  "$(call note.restoreVersion "$(nv "$vid" '"v":42')" >/dev/null; call note.get "$(nv "$vid")")"
check "the spec alias reaches the spec's version 1" '[{"type":"snapshot","v":1,' "$(call note.listVersions "$(nv spec)")"
for i in $(seq 1 52); do call note.update "$(nv "$vid" "\"content\":\"edit $i\"")" >/dev/null; done
check "history keeps the newest 50 versions (v6..v55)" '50 6 55' \
  "$(call note.listVersions "$(nv "$vid")" | python3 -I -c 'import json,sys; a=json.load(sys.stdin); print(len(a), a[0]["v"], a[-1]["v"])')"
call note.delete "$(nv "$vid")" >/dev/null
check "deleting a note deletes its versions" '0' \
  "$(python3 -I -c 'import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("select count(*) from note_version where note_id=?", (sys.argv[2],)).fetchone()[0])' "$data/intentd.db" "$vid")"

check "unknown method is -32601" '"code":-32601' "$(call nope.nope)"
check "wrong jsonrpc version is -32600" '"code":-32600' "$(raw '{"jsonrpc":"1.0","id":1,"method":"system.status"}')"
check "top-level array is -32600" '"code":-32600' "$(raw '[{"jsonrpc":"2.0","id":1,"method":"system.status"}]')"
check "invalid JSON is -32700" '"code":-32700' "$(raw '{nope')"
check "id null gets a response" '"id":null,"result"' "$(raw '{"jsonrpc":"2.0","id":null,"method":"system.status"}')"
check "notification gets no response" '<no response>' "$(raw '{"jsonrpc":"2.0","method":"system.status"}')"
check "positional params are coerced to {}" '"running":true' "$(raw '{"jsonrpc":"2.0","id":2,"method":"system.status","params":[1,2]}')"

# ---- Events (§6.1–6.5) ----
events() { python3 -I "$root/scripts/eventprobe.py" "$sock" "$@" 2>&1 || true; }
flow="$(events flow)"
check "events.subscribe returns a ws-sub id" '"subscriptionId": "ws-sub-' "$flow"
check "workspace and note mutations arrive in order" \
  '"events": "workspace:created,note:created:create,note:updated:update,note:deleted:delete"' "$flow"
check "events.event carries exactly type/workspaceId/id/timestamp/actor/data, a UUIDv7 id and the system actor" \
  '"shape": "ok"' "$flow"
check "workspace:created carries workspaceId and workspace" '"workspacePayload": true' "$flow"
check "note events carry noteId, title and action" '"noteData": {"noteId": "note-' "$flow"
filters="$(events filters)"
check "a workspaceId-scoped subscription sees only that workspace" '"scoped": true' "$filters"
check "an exact type matches only that type, across workspaces" '"exact": true' "$filters"
check "replaceGroup removes the earlier subscription" '"replaced": true' "$filters"
unsub="$(events unsubscribe)"
check "events.unsubscribe succeeds, then stops delivery" '"first": {"success": true}' "$unsub"
check "a second events.unsubscribe is success:false" '"again": {"success": false}' "$unsub"
check "nothing arrives after unsubscribe" '"afterwards": 0' "$unsub"
restore_ev="$(events restore)"
check "note.restoreVersion emits one note:updated" 'ok' \
  "$([[ "${restore_ev% expected *}" == "${restore_ev#* expected }" ]] && echo "ok: $restore_ev")"
check "another connection cannot unsubscribe it" '"success": false' "$(events foreign)"
check "empty eventTypes is invalid-params" '"code": "invalid-params"' "$(events call events.subscribe '{"eventTypes":[]}')"
check "missing eventTypes is invalid-params" 'eventTypes must be a non-empty array' "$(events call events.subscribe '{}')"
check "events.unsubscribe without an id is invalid-params" 'subscriptionId is required' "$(events call events.unsubscribe '{}')"
race="$(events reply-first 3)"
check "events flow while subscribing under load" 'ok' "$([[ "$race" =~ events=[1-9] ]] && echo ok)"
check "every subscribe reply precedes its first event under load" 'early=0' "$race"

check "data survives a restart (stop)" '"ok":true' "$(call system.shutdown)"
wait "$daemon" || true
"$bin" --data-dir "$data" serve 2>>"$data/daemon.log" &
daemon=$!
for _ in $(seq 1 100); do [[ -S "$sock" ]] && break; sleep 0.02; done
check "data survives a restart (read)" '"java-port-2"' "$(call workspace.list)"

# ---- WSS listener (§1.1, §1.2, §2, §4) ----
field() { python3 -I -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }
probe() { python3 -I "$root/scripts/wsprobe.py" "$@" 2>&1 || true; }
restart_daemon() {
  "$bin" --data-dir "$data" stop >/dev/null 2>&1 || true
  wait "$daemon" || true
  "$bin" --data-dir "$data" serve 2>>"$data/daemon.log" &
  daemon=$!
  for _ in $(seq 1 100); do [[ -S "$sock" ]] && break; sleep 0.02; done
}

check "WSS is off by default" '"listenMode":"uds"' "$(call system.status)"
check "pairing.getInfo with the listener down is listener-down" '"code":"listener-down"' "$(call pairing.getInfo)"
check "settings.update enables WSS live" '"path":"server.wsApi.enabled","value":true' \
  "$(call settings.update '{"changes":[{"path":"server.wsApi.enabled","value":true}]}')"
check "system.status reports both transports" '"transports":["uds","wss"]' "$(call system.status)"
info="$(call server.pairingInfo)"
port="$(printf '%s' "$info" | field port)"
token="$(printf '%s' "$info" | field token)"
fp="$(printf '%s' "$info" | field certFingerprint)"
check "first start selects a port from 5181 up (got $port)" 'ok' "$( ((port >= 5181)) && echo ok)"
check "selected port is persisted" "\"server.wsApi.port\":$port" "$(cat "$data/config.json")"
check "token is 64 hex chars" 'ok' "$([[ "$token" =~ ^[0-9a-f]{64}$ ]] && echo ok)"
check "secret and key files are 0600" '600 600' "$(stat -c %a "$data/secrets.json" "$data/ws-key.pem" | tr '\n' ' ')"
check "pairing.getInfo on a loopback bind names the fix" 'bound to loopback only' "$(call pairing.getInfo)"
check "GET /health over TLS" '{"status":"ok","clients":' "$(curl -sk "https://127.0.0.1:$port/health")"
check "plain HTTP to the TLS port fails" 'no-http' "$(curl -s --max-time 3 "http://127.0.0.1:$port/health" >/dev/null 2>&1 || echo no-http)"

p=(--port "$port" --token "$token" --fp "$fp")
check "TLS fingerprint matches certFingerprint (pinning)" 'pinned' "$(probe "${p[@]}" fingerprint)"
check "a wrong pinned fingerprint is rejected" 'fingerprint mismatch' "$(probe --port "$port" --token "$token" --fp "AA:BB" fingerprint)"
check "upgrade with Authorization: Bearer is 101" '101' "$(probe "${p[@]}" status header)"
check "upgrade with ?token= is 101" '101' "$(probe "${p[@]}" status query)"
check "upgrade without a token is 401" '401' "$(probe "${p[@]}" status none)"
check "upgrade with a wrong token is 401" '401' "$(probe "${p[@]}" status bad)"
check "cross-origin upgrade is 403" '403' "$(probe "${p[@]}" status header https://evil.example)"
check "Origin: null is 403" '403' "$(probe "${p[@]}" status header null)"
check "loopback origin is allowed" '101' "$(probe "${p[@]}" status header http://localhost:5173)"
check "file:// origin is allowed" '101' "$(probe "${p[@]}" status header file://)"
check "/tunnel (not ported) is 404" '404' "$(probe "${p[@]}" status header - /tunnel)"

check "JSON-RPC over WSS" '"transports":["uds","wss"]' "$(probe "${p[@]}" call system.status)"
check "notes are shared across transports" '"java-port"' "$(probe "${p[@]}" call workspace.list)"
probe "${p[@]}" subscribe '{"eventTypes":["note:*"],"workspaceId":"java-port"}' 1 >"$data/sub.out" &
subscriber=$!
for _ in $(seq 1 100); do grep -q ready "$data/sub.out" 2>/dev/null && break; sleep 0.05; done
call note.create '{"workspaceId":"java-port","title":"Over UDS"}' >/dev/null
wait "$subscriber" || true
check "a WSS subscriber receives events from UDS mutations" 'events note:created' "$(cat "$data/sub.out")"
check "system.shutdown over WSS is -32001" '"code":-32001' "$(probe "${p[@]}" call system.shutdown)"
check "server.pairingInfo over WSS is -32001" '"code":-32001' "$(probe "${p[@]}" call server.pairingInfo)"
check "disabling WSS from WSS is refused" 'use UDS' \
  "$(probe "${p[@]}" call settings.update '{"changes":[{"path":"server.wsApi.enabled","value":false}]}')"
check "fragmented message with an interleaved ping" 'pong+' "$(probe "${p[@]}" fragmented)"
check "binary frame closes with 1003" 'closed 1003' "$(probe "${p[@]}" binary)"
check "unmasked client frame closes with 1002" 'closed 1002' "$(probe "${p[@]}" unmasked)"
check "41 MiB message closes with 1009" 'closed 1009' "$(probe "${p[@]}" oversize 41943041)"
check "a peer that never pongs is reaped" 'dropped after' "$(probe "${p[@]}" idle 10)"

check "server.rotateToken returns a new token" '"token":"' "$(call server.rotateToken)"
new_token="$(call server.pairingInfo | field token)"
check "the old token is now 401" '401' "$(probe "${p[@]}" status header)"
check "the new token is 101" '101' "$(probe --port "$port" --token "$new_token" --fp "$fp" status header)"
p=(--port "$port" --token "$new_token" --fp "$fp")

probe "${p[@]}" await-close >"$data/await.out" &
waiter=$!
for _ in $(seq 1 100); do grep -q ready "$data/await.out" 2>/dev/null && break; sleep 0.05; done
call settings.update '{"changes":[{"path":"server.wsApi.enabled","value":false}]}' >/dev/null
wait "$waiter" || true
check "disabling WSS closes clients with 1001" 'closed 1001' "$(cat "$data/await.out")"
check "listener is down after disable" 'down' "$(curl -sk --max-time 2 "https://127.0.0.1:$port/health" >/dev/null 2>&1 || echo down)"

call settings.update '{"changes":[{"path":"server.wsApi.enabled","value":true}]}' >/dev/null
restart_daemon
check "WSS starts at boot on the saved port" "\"port\":$port" "$(call system.status)"
check "the certificate is reused across restarts" "\"certFingerprint\":\"$fp\"" "$(call server.pairingInfo)"
check "boot WSS still serves JSON-RPC" '"running":true' "$(probe "${p[@]}" call system.status)"

idata="$(mktemp -d)"
printf '{"server.wsApi.enabled":true}\n' >"$idata/config.json"
INTENTD_TCP_PORT=0 "$bin" --data-dir "$idata" serve --insecure 2>"$idata/daemon.log" &
insecure_daemon=$!
for _ in $(seq 1 100); do [[ -S "$idata/intentd.sock" ]] && break; sleep 0.02; done
iport="$("$bin" --data-dir "$idata" call system.status | field port)"
check "insecure mode serves plain ws without a token (port $iport)" '"running":true' \
  "$(python3 -I "$root/scripts/wsprobe.py" --port "$iport" --insecure call system.status 2>&1)"
check "insecure mode logs a warning" 'WARNING: insecure mode' "$(cat "$idata/daemon.log")"
"$bin" --data-dir "$idata" stop >/dev/null 2>&1 || true
wait "$insecure_daemon" || true
rm -rf "$idata"

rss_kb="$(ps -o rss= -p "$daemon" | tr -d ' ')"
{
  echo
  echo "**$pass checks passed.** Startup to socket: ${ready_ms} ms. Daemon RSS after the run: ${rss_kb} KiB."
  echo "Binary size: $(du -h "$bin" | cut -f1)."
} >>"$report"
echo "E2E passed ($pass checks). Report: $report"
