#!/usr/bin/env bash
# End-to-end check of the native binary over its Unix socket.
# Writes a transcript to target/e2e-report.md and exits nonzero on the first failed check.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
bin="${BIN:-$root/target/intentd-java}"
report="$root/target/e2e-report.md"
data="$(mktemp -d)"
sock="$data/intentd.sock"
pass=0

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

check "unknown method is -32601" '"code":-32601' "$(call nope.nope)"
check "wrong jsonrpc version is -32600" '"code":-32600' "$(raw '{"jsonrpc":"1.0","id":1,"method":"system.status"}')"
check "top-level array is -32600" '"code":-32600' "$(raw '[{"jsonrpc":"2.0","id":1,"method":"system.status"}]')"
check "invalid JSON is -32700" '"code":-32700' "$(raw '{nope')"
check "id null gets a response" '"id":null,"result"' "$(raw '{"jsonrpc":"2.0","id":null,"method":"system.status"}')"
check "notification gets no response" '<no response>' "$(raw '{"jsonrpc":"2.0","method":"system.status"}')"
check "positional params are coerced to {}" '"running":true' "$(raw '{"jsonrpc":"2.0","id":2,"method":"system.status","params":[1,2]}')"

check "data survives a restart (stop)" '"ok":true' "$(call system.shutdown)"
wait "$daemon" || true
"$bin" --data-dir "$data" serve 2>>"$data/daemon.log" &
daemon=$!
for _ in $(seq 1 100); do [[ -S "$sock" ]] && break; sleep 0.02; done
check "data survives a restart (read)" '"java-port-2"' "$(call workspace.list)"

rss_kb="$(ps -o rss= -p "$daemon" | tr -d ' ')"
{
  echo
  echo "**$pass checks passed.** Startup to socket: ${ready_ms} ms. Daemon RSS after the run: ${rss_kb} KiB."
  echo "Binary size: $(du -h "$bin" | cut -f1)."
} >>"$report"
echo "E2E passed ($pass checks). Report: $report"
