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
# Never provision under the real ~/intent/workspaces.
export INTENTD_WORKSPACES_DIR="$data/workspaces"
export INTENTD_USER_SPECIALISTS_DIR="$data/user-specialists" CLAUDE_CONFIG_DIR="$data/claude-config"
# Skill tiers, user plugins and the bundled intent-app kit live under HOME: keep them in the temp dir.
export HOME="$data/home"; mkdir -p "$HOME"
# The MCP health sweep runs every 300 ms so the e2e sees a killed server restart.
export INTENTD_MCP_HEALTH_INTERVAL_MS=300
# Hermetic git: no global or system config (identity, hooks paths, aliases).
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
# Local test submodules use file:// URLs (git 2.34 blocks that transport for submodules by default),
# and every repository-cache use refreshes, so the e2e exercises the refresh path.
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=protocol.file.allow GIT_CONFIG_VALUE_0=always INTENTD_CACHE_FRESH_TTL_SECS=0
# The agent environment sets a git identity; the checks expect the repository config to decide.
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL
export INTENTD_HEARTBEAT_INTERVAL_MS=300 INTENTD_HEARTBEAT_TIMEOUT_MS=1000
export INTENTD_LINE_ATTRIBUTION_DEBOUNCE_MS=400  # intentd waits 5 s; the e2e need not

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

ws="$(call workspace.create '{"title":"Java Port","initialAgent":{"prompt":"Java port"}}')"
check "workspace.create slugs the id from the initial prompt" '"id":"java-port"' "$ws"
check "workspace.create avoids id collisions" '"id":"java-port-2"' "$(call workspace.create '{"title":"Java Port","initialAgent":{"prompt":"Java port"}}')"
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
check "client writes carry the user author and contentLength" '"author":{"id":"user","name":"User","type":"user"},"title":"History","contentLength":3}' \
  "$(call note.listVersions "$(nv "$vid")")"
check "the spec seed carries the system author" '"author":{"id":"system","name":"intentd","type":"system"},"title":"Spec"' \
  "$(call note.listVersions "$(nv spec)")"
check "note.create trims edge whitespace" '"content":"  indented\nend",' \
  "$(call note.create '{"workspaceId":"java-port","title":"Trim","content":"\n\n  indented\nend \n\n"}')"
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

# ---- note.setContent and the three-way merge (§5.2) ----
newnote() { call note.create "{\"workspaceId\":\"java-port\",\"title\":\"$1\",\"content\":\"$2\"}" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["note"]["id"])'; }
sc() { call note.setContent "{\"workspaceId\":\"java-port\",\"noteId\":\"$1\"${2:+,$2}}"; }
m="$(newnote Merge 'line one\nline two\nline three')"
exact="$(sc "$m" '"content":"line one\nline 2\nline three","expectedVersion":0')"
check "setContent at the current rev replaces the text" '"newContent":"line one\nline 2\nline three",' "$exact"
check "setContent reports oldContent, previousTitle and the new rev" '"previousTitle":"Merge",' "$exact"
check "setContent returns the conversion fields and rev 1" '"convertedCount":0,"createdTaskNoteIds":[],"createdTasks":[],"warnings":[],"rev":1}' "$exact"
check "a stale write merges onto the current text" '"newContent":"line one\nline 2\nline 3",' \
  "$(sc "$m" '"content":"line one\nline two\nline 3","expectedVersion":0')"
sc "$m" '"content":"line XY\nline 2\nline 3","expectedVersion":2' >/dev/null
check "overlapping edits keep current then incoming text" '"newContent":"line XYZ\nline 2\nline 3",' \
  "$(sc "$m" '"content":"line Z\nline 2\nline 3","expectedVersion":2')"
check "every setContent appends a version" '"v":5,' "$(call note.listVersions "$(nv "$m")")"
check "an expectedVersion above the stored rev is -32005 with the current note" '"code":-32005,"message":"Conflict","data":{"code":"conflict","current":{' \
  "$(sc "$m" '"content":"x","expectedVersion":99')"
check "with no snapshot at or below the rev, the write lands as sent" '"newContent":"fresh text one\nfresh text two",' \
  "$(sc "$m" '"content":"fresh text one\nfresh text two","expectedVersion":-1')"
cb="$(newnote Checks '- [ ] task one\n- [ ] task two')"
sc "$cb" '"content":"- [x] task one\n- [ ] task two","expectedVersion":0' >/dev/null
check "a conflicting checkbox marker is repaired to the current marker" '"newContent":"- [x] task one\n- [ ] task two",' \
  "$(sc "$cb" '"content":"- [/] task one\n- [ ] task two","expectedVersion":0')"
long="$(newnote Long 'aaaaaaaaaa bbbbbbbbbb cccccccccc dddddddddd eeeeeeeeee')"
check "a write over 50% shorter needs confirmReplacement" 'CONTENT REDUCTION DETECTED: Your new content (5 chars) is 91% shorter than the existing content (54 chars)' \
  "$(sc "$long" '"content":"short"')"
check "the reduction refusal is -32603 and writes nothing" '"code":-32603' "$(sc "$long" '"content":"short"')"
check "confirmReplacement allows the shorter write" '"newContent":"short",' "$(sc "$long" '"content":"short","confirmReplacement":true')"
check "short text ending in ... is refused as truncated" 'Content appears to be truncated' "$(sc "$long" '"content":"cut off..."')"
check "blank text is refused" 'Content cannot be empty.' "$(sc "$long" '"content":" \n\t","confirmReplacement":true')"
check "a quoted payload is unwrapped" '"newContent":"quoted words",' "$(sc "$long" '"content":"\"quoted words\""')"
check "numbered note.read text is refused" 'Content looks like the line-numbered display' "$(sc "$long" '"content":"   1 | a\n   2 | b"')"
check "missing content is invalid-params" 'Missing required parameter: content' "$(sc "$long" '')"
check "baseContentBytes must match the base size" '"code":"content-base-mismatch","baseContentBytes":3,"resolvedBaseBytes":12}' \
  "$(sc "$long" '"content":"quoted wordz","baseContentBytes":3')"
check "a matching baseContentBytes writes" '"newContent":"quoted wordz",' "$(sc "$long" '"content":"quoted wordz","baseContentBytes":12')"
check "a negative baseContentBytes is invalid-params" 'baseContentBytes must be a non-negative integer' "$(sc "$long" '"content":"x","baseContentBytes":-1')"
check "a missing note is -32603 Note not found" '"code":-32603,"message":"Internal error","data":"Note not found: nope"' "$(sc nope '"content":"x"')"

# ---- note.add / note.edit / note.editLines (§5.2) ----
op() { call "$1" "{\"workspaceId\":\"java-port\",\"noteId\":\"$2\"${3:+,$3}}"; }
s="$(newnote Surgical '# Title\nbody')"
check "internal errors are intentd's bare \"Internal error\" with the detail as data" '{"code":-32603,"message":"Internal error","data":"Heading not found: \"Nope\". Use position=\"end\" or specify an existing heading."}' \
  "$(op note.add "$s" '"content":"more","position":"after:Nope"')"
check "note.add appends after a blank line" '"ok":true,"noteId":"'"$s"'","addedLength":4,"totalLength":18,"position":"at end","oldContent":"# Title\nbody","newContent":"# Title\nbody\n\nmore",' \
  "$(op note.add "$s" '"content":"more"')"
check "note.add at start with a heading" '"position":"at start","oldContent":"# Title\nbody\n\nmore","newContent":"## H\n\nfirst\n\n# Title\nbody\n\nmore",' \
  "$(op note.add "$s" '"content":"first","heading":"## H","position":"start"')"
check "surgical results carry the conversion fields" '"convertedCount":0,"createdTaskNoteIds":[],"createdTasks":[],"warnings":[]}' \
  "$(op note.add "$s" '"content":"tail"')"
sec="$(newnote Sections '# A\na text\n## B\nb text')"
check "note.add after:HEADING inserts before the next heading" '"position":"after \"# A\"","oldContent":"# A\na text\n## B\nb text","newContent":"# A\na text\n\nx\n## B\nb text",' \
  "$(op note.add "$sec" '"content":"x","position":"after: # A"')"
check "note.add after a missing heading is -32603" '"code":-32603,"message":"Internal error","data":"Heading not found: \"# Z\". Use position=\"end\" or specify an existing heading."' \
  "$(op note.add "$sec" '"content":"x","position":"after:# Z"')"
check "note.add with an unknown position is -32603" 'Invalid position: \"middle\". Use \"end\", \"start\", or \"after:HEADING\".' "$(op note.add "$sec" '"content":"x","position":"middle"')"
empty="$(newnote Empty '')"
check "note.add to an empty note trims the leading blank lines" '"newContent":"x",' "$(op note.add "$empty" '"content":"x"')"
check "note.add refuses numbered note.read text" 'Content looks like the line-numbered display' "$(op note.add "$sec" '"content":"   1 | a\n   2 | b"')"
ed="$(newnote Edit 'say 😀 hello hello')"
check "note.edit replaces the first match and counts code points" '"oldTextLength":5,"newTextLength":3,"matchPosition":6,"oldContent":"say 😀 hello hello","newContent":"say 😀 bye hello",' \
  "$(op note.edit "$ed" '"old":"hello","new":"bye"')"
check "note.edit with no match is -32603 and names the search" 'Text not found in note. Make sure old matches exactly (including whitespace and line breaks).\n\nNote content length: 15 chars.\n\nSearched for:\nnope' \
  "$(op note.edit "$ed" '"old":"nope","new":"x"')"
check "note.edit with an empty old is -32603" '"code":-32603,"message":"Internal error","data":"old is required and cannot be empty"' "$(op note.edit "$ed" '"old":"","new":"x"')"
check "note.edit on an empty note writes new" '"oldTextLength":0,"newTextLength":4,"matchPosition":-1,' "$(op note.edit "$(newnote Blank '')" '"old":"zzz","new":"init"')"
check "note.edit without new is invalid-params" 'Missing required parameter: new' "$(op note.edit "$ed" '"old":"bye"')"
ln="$(newnote Lines 'one\ntwo\nthree\nfour')"
check "note.editLines replaces lines 2-3" '"startLine":2,"endLine":3,"totalLinesBefore":4,"totalLinesAfter":3,"oldContent":"one\ntwo\nthree\nfour","newContent":"one\nTWO+THREE\nfour",' \
  "$(op note.editLines "$ln" '"start":2,"end":3,"content":"TWO+THREE"')"
check "note.editLines with empty content deletes the lines" '"newContent":"one\nfour",' "$(op note.editLines "$ln" '"start":"2abc","end":2.9,"content":""')"
check "note.editLines past the end is -32603" '"message":"Internal error","data":"end (9) exceeds total lines in note (2)"' "$(op note.editLines "$ln" '"start":1,"end":9,"content":"x"')"
check "note.editLines start > end is -32603" 'start cannot be greater than end' "$(op note.editLines "$ln" '"start":2,"end":1,"content":"x"')"
check "note.editLines non-numeric start is a positive-integer error" 'start must be a positive integer' "$(op note.editLines "$ln" '"start":"x","end":1,"content":"x"')"
check "note.editLines without start is invalid-params" 'Missing required parameter: start' "$(op note.editLines "$ln" '"end":1,"content":"x"')"
check "a surgical write to a missing note is -32603" '"code":-32603,"message":"Internal error","data":"Note not found: nope"' "$(op note.edit nope '"old":"a","new":"b"')"
check "each successful surgical write adds a version (failed ones add none)" '"v":3,"date":"' "$(call note.listVersions "$(nv "$ln")")"
check "note methods require workspaceId" '"message":"workspaceId is required"' "$(call note.add '{"noteId":"spec","content":"x"}')"

# ---- Note ids, parents and idempotency (§5.2) ----
check "note ids are UUIDv4" 'ok' "$(call note.create '{"workspaceId":"java-port","title":"Uuid"}' | python3 -I -c 'import json,re,sys; i=json.load(sys.stdin)["note"]["id"]; print("ok" if re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", i) else i)')"
check "the spec note has the literal id spec" '"note":{"id":"spec","workspaceId":"java-port","title":"Spec",' "$(call note.get '{"workspaceId":"java-port","noteId":"spec"}')"
first="$(call note.create '{"workspaceId":"java-port","title":"Once","idempotencyKey":"k-1"}')"
again="$(call note.create '{"workspaceId":"java-port","title":"Twice","idempotencyKey":"k-1"}')"
check "an idempotencyKey replay returns the stored result" 'same' "$([[ "$first" == "$again" ]] && echo same || echo "differs: $again")"
check "a replay creates no second note" '1' "$(call note.list '{"workspaceId":"java-port","projection":"slim","limit":500}' | python3 -I -c 'import json,sys; print(sum(n["title"] in ("Once","Twice") for n in json.load(sys.stdin)["notes"]))')"
other_ws="$(call workspace.create '{"title":"Other Keys"}' | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["workspace"]["id"])')"
check "the same key in another workspace creates a note" '"title":"Elsewhere"' "$(call note.create "{\"workspaceId\":\"$other_ws\",\"title\":\"Elsewhere\",\"idempotencyKey\":\"k-1\"}")"
parent="$(newnote Parent 'p')"
child="$(call note.create "{\"workspaceId\":\"java-port\",\"title\":\"Child\",\"parentId\":\"$parent\"}" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["note"]["id"])')"
check "an unknown parentId is accepted, as in intentd" '"parentId":"no-such-note"' "$(call note.create '{"workspaceId":"java-port","title":"Orphan","parentId":"no-such-note"}')"
call note.delete "{\"workspaceId\":\"java-port\",\"noteId\":\"$parent\"}" >/dev/null
check "deleting a parent clears its children's parentId" '"parentId":null' "$(op note.get "$child")"

# ---- Assets (§5.2 note.saveAsset / readAsset / readAssetChunk) ----
saved="$(call note.saveAsset '{"workspaceId":"java-port","data":"aGVsbG8=","mimeType":"image/png","originalName":"hi.png"}')"
aid="$(printf '%s' "$saved" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["assetId"])')"
check "saveAsset ids are <base36 millis>-<intentd's DefaultHasher hash8><ext>" 'ok' "$([[ "$aid" =~ ^[0-9a-z]+-fb1cafa5\.png$ ]] && echo ok || echo "$aid")"
check "saveAsset returns the path under <data-dir>/assets and a workspace-asset url" "\"path\":\"$data/assets/java-port/$aid\",\"url\":\"workspace-asset://java-port/$aid\"}" "$saved"
meta_expect="$(printf '{\n  "id": "%s",\n  "originalName": "hi.png",\n  "mimeType": "image/png",\n  "size": 5,\n  "createdAt": "' "$aid")"
check "the sidecar is intentd's pretty meta JSON" "$meta_expect" "$(cat "$data/assets/java-port/$aid.meta.json")"
check "a data: URL prefix is stripped before hashing and decoding" '-fb1cafa5.jpg"' "$(call note.saveAsset '{"workspaceId":"java-port","data":"data:image/jpeg;base64,aGVsbG8=","mimeType":"image/jpeg"}')"
check "readAsset by id returns the data" "{\"assetId\":\"$aid\",\"mimeType\":\"image/png\",\"data\":\"aGVsbG8=\",\"sizeKb\":0}" "$(call note.readAsset "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\"}")"
check "readAsset by workspace-asset url" "\"data\":\"aGVsbG8=\"" "$(call note.readAsset "{\"workspaceId\":\"java-port\",\"asset\":\"workspace-asset://java-port/$aid\"}")"
check "readAsset maxBytes adds truncated and totalBytes" '"sizeKb":0,"truncated":false,"totalBytes":5}' "$(call note.readAsset "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"maxBytes\":1}")"
check "readAsset maxBytes must be a positive integer" 'maxBytes must be a positive integer' "$(call note.readAsset "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"maxBytes\":0}")"
check "readAssetChunk serves one window" "{\"content\":\"ZWxs\",\"bytesRead\":3,\"size\":5,\"assetId\":\"$aid\",\"mimeType\":\"image/png\"}" \
  "$(call note.readAssetChunk "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"offset\":1,\"length\":3}")"
check "readAssetChunk past the end reads nothing" '"content":"","bytesRead":0,"size":5' "$(call note.readAssetChunk "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"offset\":10,\"length\":3}")"
check "readAssetChunk length 0 is invalid-params" '"code":-32602,"message":"length must be positive"' "$(call note.readAssetChunk "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"offset\":0,\"length\":0}")"
check "readAssetChunk without offset is invalid-params" 'Missing required parameter: offset' "$(call note.readAssetChunk "{\"workspaceId\":\"java-port\",\"asset\":\"$aid\",\"length\":3}")"
check "an unsupported MIME type is invalid-params" '"code":-32602,"message":"unsupported asset MIME type: text/plain"' "$(call note.saveAsset '{"workspaceId":"java-port","data":"aGVsbG8=","mimeType":"text/plain"}')"
check "bad base64 is -32603 with the base64 crate's message" '"code":-32603,"message":"Internal error","data":"Failed to save asset: Invalid padding"' "$(call note.saveAsset '{"workspaceId":"java-port","data":"QQ","mimeType":"image/png"}')"
check "a missing asset is -32603" '"message":"Internal error","data":"Failed to read asset: No such file or directory (os error 2)"' "$(call note.readAsset '{"workspaceId":"java-port","asset":"nope.png"}')"
check "an asset id cannot leave the workspace folder" '"message":"Internal error","data":"Failed to read asset: No such file or directory (os error 2)"' "$(call note.readAsset '{"workspaceId":"java-port","asset":"../../intentd.db"}')"
check "a malformed workspace-asset url is -32603" 'Invalid workspace-asset URL format: workspace-asset://x' "$(call note.readAsset '{"workspaceId":"java-port","asset":"workspace-asset://x"}')"

# ---- Line attribution (§5.2.1) ----
la="$(python3 -I "$root/scripts/noteprobe.py" "$sock" attribution 2>&1 || true)"
check "lineAttribution.load is null before the first computation" '"before": null' "$la"
check "computeNow answers ok" '"computeNow": {"ok": true}' "$la"
check "each line is attributed to the version that last changed it" '"lineVersions": {"1": 2, "2": 3, "3": 3}' "$la"
check "attributions carry the version author and a millisecond timestamp" '"author": {"id": "user", "name": "User", "type": "user"}' "$la"
check "attribution keys are in intentd's string order" '"keyOrder": ["1", "10", "11", "2", "3"' "$la"
check "maxLines pages with truncated and nextStartLine" '"page": {"keys": ["1", "2"], "truncated": true, "nextStartLine": 3}' "$la"
check "startLine reads on" '"fromLine10": ["10", "11"]' "$la"
check "a content write recomputes after the debounce and emits line-attribution:updated" '"debounced": true, "event": "line-attribution:updated"' "$la"
check "a metadata write schedules no recompute" '"metadataOnly": true' "$la"
check "startLine 0 is invalid-params" 'startLine must be a positive integer' "$(op note.lineAttribution.load "$m" '"startLine":0')"
check "lineAttribution on a missing note is not-found" '"code":-32602,"message":"not found: note nope","data":{"code":"not-found"}' "$(op note.lineAttribution.load nope)"
check "version methods on a missing note say intentd's not-found" '"message":"not found: note nope"' "$(op note.listVersions nope)"
check "a missing version says intentd's not-found" "\"message\":\"not found: note version $m@99\"" "$(op note.getVersion "$m" '"v":99')"

# ---- note.updateMetadata and note.listTasks (§5.2) ----
md="$(newnote Meta 'body')"
check "note.updateMetadata sets title and tags and bumps rev" '"ok":true,"noteId":"'"$md"'","title":"Renamed","tags":["a","b"],"updatedAt":"' \
  "$(op note.updateMetadata "$md" '"title":"Renamed","tags":" a, b ,,"')"
check "note.updateMetadata reports the new rev" '"rev":2}' "$(op note.updateMetadata "$md" '"tags":["c",5," "]')"
check "array tags keep trimmed non-empty strings" '"tags":["c"]' "$(op note.get "$md")"
check "metadata writes add no version" '[{"type":"snapshot","v":1,' "$(call note.listVersions "$(nv "$md")")"
check "a stale expectedVersion is -32005" '"code":-32005' "$(op note.updateMetadata "$md" '"title":"x","expectedVersion":0')"
check "the spec title cannot change" '{"ok":true,"noteId":"spec","skipped":true,"reason":"spec title cannot be modified"}' \
  "$(op note.updateMetadata spec '"title":"Other"')"
check "the spec tags can change" '"title":"Spec","tags":["spec","x"],' "$(op note.updateMetadata spec '"title":"Other","tags":"spec,x"')"
check "updateMetadata needs a title or tags" '"code":-32603,"message":"Internal error","data":"At least one of title or tags must be provided"' "$(op note.updateMetadata "$md" '')"
tk="$(newnote Tasks '- [ ] one\n* [x] two\n  - [/] three\ntext\n- [X] [Label](intent://local/task/t-1) more\n- [ ] keep <!--agent:a1--> me\n- [ ]\n-[x]nospace')"
check "note.listTasks parses checkbox lines, links and agent comments" \
  '{"tasks":[{"lineNumber":1,"text":"one","status":"todo","taskNoteId":null,"linkedTaskNoteId":null},{"lineNumber":2,"text":"two","status":"done","taskNoteId":null,"linkedTaskNoteId":null},{"lineNumber":3,"text":"three","status":"in-progress","taskNoteId":null,"linkedTaskNoteId":null},{"lineNumber":5,"text":"Label","status":"done","taskNoteId":"t-1","linkedTaskNoteId":"t-1"},{"lineNumber":6,"text":"keep  me","status":"todo","taskNoteId":null,"linkedTaskNoteId":null},{"lineNumber":8,"text":"nospace","status":"done","taskNoteId":null,"linkedTaskNoteId":null}],"nextToken":null}' \
  "$(op note.listTasks "$tk")"
tok="$(op note.listTasks "$tk" '"limit":2' | python3 -I -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["nextToken"]))')"
check "note.listTasks pages by line with nextToken" '{"tasks":[{"lineNumber":3,' "$(op note.listTasks "$tk" "\"limit\":2,\"nextToken\":$tok")"
check "a note.listTasks token for another note is invalid" 'invalid nextToken' "$(op note.listTasks "$md" "\"nextToken\":$tok")"
tasks_huge="$(python3 -I "$root/scripts/noteprobe.py" "$sock" tasks 2>&1 || true)"
check "a task line over the budget is split and resumed by textOffset" \
  '"pages": 3, "lines": [1, 2, 2, 3], "rebuilt": true, "firstCut": {"textTruncated": true, "textOffset": null}' "$tasks_huge"

# ---- Tasks: model, reads, status and relations (§5.4) ----
tp="$(python3 -I "$root/scripts/taskprobe.py" "$sock" 2>&1 || true)"
check "task.markAsTask answers ok and emits note:updated then task:created" '"mark": {"ok": true, "noteId": "A", "status": "not_started"}, "markEvents": ["note:created", "note:created", "note:updated", "task:created",' "$tp"
check "task.get serves the WorkspaceTask projection" '"get": {"id": "A", "title": "Task A", "status": "not_started", "updatedAt": "' "$tp"
check "metadata.task keeps intentd's field order (acceptance criteria from a JSON string)" '"meta": {"status": "not_started", "acceptanceCriteria": ["one", "two"], "estimatedEffort": "small"}' "$tp"
check "dependsOn may not name the task itself or a non-task" '"relErrors": ["dependsOn cannot reference the task itself (A)", "dependsOn references nope which is not a task note in this workspace"]' "$tp"
check "task.setRelations dedups and echoes the relations" '"rel": {"ok": true, "noteId": "A", "dependsOn": ["B"], "conflictsWith": []}' "$tp"
check "a dependency cycle is refused with its path" '"cycle": "dependsOn would create a cycle: B -> A -> B"' "$tp"
check "note.get projects the computed unmetDependsOn" '"unmetGet": ["B"]' "$tp"
check "task.list rows carry dependsOn and unmetDependsOn" '"specLinked": false, "dependsOn": ["B"], "unmetDependsOn": ["B"]}' "$tp"
check "a dependsOn change emits task:ready-tasks-changed with reason relations-changed" '"relEvents": [["note:updated", null], ["task:ready-tasks-changed", "relations-changed"]]' "$tp"
check "task.createPrerequisite strips markdown from the title and emits note:created and task:created" '"pre": {"title": "Bold pre", "dependent": "spec"}, "preEvents": ["note:created", "task:created"]' "$tp"
check "task stats count the spec's linked children" '"stats": {"total": 1, "completed": 1, "inProgress": 0}, "linked": [false, true]' "$tp"
check "task.updateNoteStatus returns the note with its new rev (intentd returns the old one) and completedAt" '"done": {"status": "complete", "rev": true, "completedAt": true}' "$tp"
check "a status change emits status-changed, ready-tasks, the dependent's note:updated, then materializes linked checkboxes" \
  '"statusEvents": [["task:status-changed", "complete"], ["task:ready-tasks-changed", ["A"]], ["note:updated", "A"], ["note:updated", "spec"], ["note:updated", "C"]]' "$tp"
check "linked checkboxes follow the task status, written by the system author" '"cContent": "- [x] [B](intent://local/task/B)\n- [ ] other", "cAuthor": "system", "unmetAfter": null' "$tp"
check "task.getMyTask serves status, subtasks and agents" '"mine": {"noteId": "B", "status": "complete", "subtasks": [], "assignedAgents": []}' "$tp"
check "task.list pages with limit and nextToken, rows stamped with workspaceId" '"paged": {"rows": 1, "workspaceId": true, "next": true, "page2": 1}' "$tp"
check "task errors follow intentd" '"errors": {"badStatus": "Invalid status: done. Must be one of: not_started, waiting, discussion_needed, blocked, in_progress, review_required, complete, cancelled", "notTask": "Note is not a task. Use markAsTask() first.", "stale": -32005, "markBad": "Invalid status: nope", "getMissing": "Task not found", "listBad": "Invalid status: nope. Must be one of:' "$tp"
check "missing dependent and missing task note messages" '"preMissing": "Dependent note not found: nope", "myMissing": "not found: task note nope"}' "$tp"
check "task.updateStatus sets a plain checkbox by its text and emits note:updated" '"plain": {"ok": true, "noteId": "D", "taskText": "alpha", "status": "done"}, "plainEvents": [["note:updated", "D"]]' "$tp"
check "task.update rewrites one line's text and status, guarded by expected" \
  '"lineUpd": {"ok": true, "noteId": "D", "lineNumber": 2, "previousText": "beta", "newText": "gamma", "status": "in-progress"}, "lineUpdEvents": [["note:updated", "D"]], "plainContent": "- [x] alpha\n  - [/] gamma\n\nplain text"' "$tp"
check "task.updateStatus on a linked line moves the task, then materializes the line" \
  '"redirect": {"ok": true, "noteId": "E", "taskText": "A link", "status": "in-progress"}, "redirectEvents": [["task:status-changed", "A"], ["task:ready-tasks-changed", null], ["note:updated", "E"]], "aStatus": "in_progress", "eAfter": "- [/] [A link](intent://local/task/A)"' "$tp"
check "task.update with only a status on a linked line writes the task, not the parent" \
  '"lineRedirect": {"ok": true, "noteId": "E", "lineNumber": 1, "previousText": "[A link](intent://local/task/A)", "newText": "[A link](intent://local/task/A)", "status": "done"}, "lineRedirectEvents": [["task:status-changed", "A"], ["task:ready-tasks-changed", null], ["note:updated", "E"]], "eDone": "- [x] [A link](intent://local/task/A)"' "$tp"
check "note.listTasks mirrors the linked task's dependsOn" '"rows": [{"lineNumber": 1, "text": "A link", "status": "done", "taskNoteId": "A", "linkedTaskNoteId": "A", "dependsOn": ["B"]}]' "$tp"
check "checkbox write errors follow intentd" \
  '"checkboxErrors": {"noText": "Task text is required to identify the task", "badWord": "Status must be '"'"'done'"'"', '"'"'todo'"'"', or '"'"'in-progress'"'"'", "missingText": "Task not found: \"zzz\". Make sure the task text matches exactly.", "noLine": "Missing required parameter: line", "neither": "Either text or status (or both) must be provided", "zero": "Line number must be a positive integer", "past": "Line 9 does not exist. Note has 4 lines.", "notTask": "Line 4 is not a task. Expected format: \"- [ ] task text\". Found: \"plain text\""' "$tp"
check "a stale expected text and a missing note are refused" '"expected": "Conflict detected: Task content has changed.\nExpected: \"nope\"\nActual: \"alpha\"\nAnother agent may have modified this task. Please re-read the note and try again.", "noNote": "Note not found: nope"}' "$tp"
check "a task under the spec can be ready (intentd never reached it)" '"readySpecChild": [["OPEN"]]' "$tp"
check "a same-status markAsTask keeps the task metadata (intentd reset it)" '"kept": {"acceptanceCriteria": true, "estimatedEffort": true, "startedAt": true, "completedAt": true}' "$tp"
check "timestamps have a fixed 9-digit fraction, so text order is time order" '"stampShape": true' "$tp"

# ---- Comments (§5.3, §6.9) ----
cp_="$(python3 -I "$root/scripts/commentprobe.py" "$sock" 2>&1 || true)"
check "comment.add anchors through the plaintext fallback and reports line and text" \
  '"added": {"success": true, "message": "Comment successfully anchored to \"daemon\"", "anchored": true, "location": {"line": 3, "anchoredText": "daemon"}}, "replay": true, "noteRev": true' "$cp_"
check "the anchor is a marker pair around the text in the note" '"content": "# Plan\n\nShip the **<!--anchor:C:start-->daemon<!--anchor:C:end-->** soon.\nThen test it."' "$cp_"
check "comment.add sends note:updated then comment:added" '"addEvents": [["note:updated", false], ["comment:added", true]]' "$cp_"
check "comment.respond replies to the newest comment of the thread" '"reply": {"parentId": true, "author": "Ada", "authorType": "agent", "thread": 2}' "$cp_"
check "a suggestion reply needs both texts" '"suggestion": "For type='"'"'suggestion'"'"', both suggestionOriginal and suggestionProposed are required"' "$cp_"
check "comment.list serves CommentThreadSummary rows with totals" \
  '"listed": {"totals": [1, 2], "keys": ["threadId", "noteId", "targetedText", "anchorId", "status", "createdAt", "lastActivity", "latestCommentAuthor", "latestCommentAuthorType", "latestCommentAt", "commentCount", "comments"], "targetedText": "daemon", "anchorId": "C:start|C:end", "next": null}' "$cp_"
check "comment.getThread finds the thread by a reply id and keeps the anchor context" '"rootContext": {"before": "# Plan\n\nShip the **", "after": "** soon.\nThen test it."}, "replies": 1' "$cp_"
check "comment.resolveThread resolves every comment of the thread" '"resolved": {"success": true, "resolved": true, "status": "resolved", "commentCount": 2}, "afterResolve": 1' "$cp_"
check "note.edit matches across anchor markers and keeps the anchor" '"edit": true, "edited": "# Plan\n\nShip the **<!--anchor:C:start-->daemon<!--anchor:C:end-->** today.\nThen test it."' "$cp_"
check "a write that removes the anchored text orphans the comment and drops its markers" '"orphan": true, "markersGone": true' "$cp_"
check "another workspace cannot read or resolve this spec's threads (intentd could)" '"specAdd": "searchContext is required and must be non-empty", "cross": "Thread not found: ' "$cp_"
check "comment.subscribe: snapshot, then a delta per add, reply, resolve (intentd sent none) and delete" \
  '"snapshot": [["snapshot", 0, [], null]]' "$cp_"
check "comment channel deltas" '"channel": [[1, ["updated"], "open", 1], [2, ["updated"], "open", 2], [3, ["updated"], "resolved", 2], [4, ["updated"], "resolved", 1]]' "$cp_"
check "comment errors follow intentd" \
  '"errors": {"dupContext": "The search context appears multiple times in the document.", "notFound": "Could not find the search context in the document.", "badId": "Invalid '"'"'commentId'"'"': nope. Must be a canonical hyphenated UUID.", "badType": "Invalid '"'"'authorType'"'"': robot. Must be '"'"'user'"'"' or '"'"'agent'"'"'.", "badSince": "Invalid '"'"'since'"'"' timestamp: yesterday. Must be ISO 8601 format.", "noThread": "Either threadId or commentId must be provided", "missingComment": "Comment not found: nope", "deleteMissing": "Failed to delete comment", "subNoNote": "noteId is required"}' "$cp_"

# ---- task.subscribe (§6.9) ----
tc="$(python3 -I "$root/scripts/taskchanprobe.py" "$sock" 2>&1 || true)"
check "task.subscribe snapshot: note-shaped task rows ending in specLinked" '"snapshot": {"seq": 0, "rows": 1, "next": null, "last": "specLinked", "specLinked": false, "task": "not_started"}' "$tc"
check "a plain note is not a task delta; marking it a task is an update" '"plain": [], "marked": [["updated", "B", "in_progress", false]]' "$tc"
check "a spec edit re-sends exactly the tasks whose specLinked flipped" '"linked": [["updated", "A", "not_started", true]], "same": []' "$tc"
check "a status change and a delete reach the task channel" '"status": [["updated", "A", "complete", true]], "deleted": [["removedIds", "B"]], "unlinked": [["updated", "A", "complete", false]]' "$tc"
check "task.subscribe without workspaceId is invalid-params" '"noWorkspace": "workspaceId is required"' "$tc"

# ---- Note primitives (§5.2) ----
pp="$(python3 -I "$root/scripts/primitiveprobe.py" "$sock" 2>&1 || true)"
check "primitive.* appends a pretty-printed ws-block and returns the trimmed content" '"keys": ["ok", "primitiveId", "noteId", "content"], "ok": true, "idMatches": true, "kind": "reference", "start": true, "end": true' "$pp"
check "addReference: symbol target and snapshot" '"ref": {"version": 1, "type": "reference", "createdBy": "agent", "target": {"kind": "symbol", "semanticId": "src/a.ts#symbol:Foo"}, "description": "the foo", "snapshot": {"code": "fn foo() {}", "filePath": "src/a.ts", "language": "typescript"}}' "$pp"
check "addCli defaults an empty cwd to ./; addPatch wraps one patch" '"cli": {"version": 1, "type": "cli", "createdBy": "agent", "command": "ls -la", "description": "list", "cwd": "./", "display": {"showCommandPrefix": "$"}}, "patch": {"version": 1, "type": "patch", "createdBy": "agent", "description": "fix", "patches": [{"filePath": "src/a.ts", "diff": "@@ -1 +1 @@"}]}' "$pp"
check "primitive errors" '"missing": "Missing required parameter: description", "noNote": "Note not found: nope"' "$pp"

# ---- Durable event log (§5.10) ----
el="$(python3 -I "$root/scripts/eventlogprobe.py" "$sock" 2>&1 || true)"
check "event.query serves stored events newest first, in intentd's Event shape" '"keys": ["id", "workspaceId", "timestamp", "type", "actor", "data"], "actor": {"type": "system", "id": "system", "name": "System"}, "types": ["note:updated", "note:created", "note:created", "note:created", "workspace:setup:completed", "note:created", "workspace:created"], "newestFirst": true' "$el"
check "event.query filters by prefix, exact type and limit" '"notesOnly": ["note:updated", "note:created", "note:created", "note:created", "note:created"], "exact": ["note:updated"], "limited": 2' "$el"
check "event.query pages with an offset token" '"page1": {"n": 2, "token": "eyJvIjoyfQ"}, "walk": true' "$el"
check "an unknown actorType matches nothing; the system actor matches all" '"unknownActor": [], "unknownActorPaged": {"items": [], "nextToken": null}, "systemActor": true' "$el"
check "line-attribution:updated is not stored" '"noTransient": true' "$el"
check "event.workspaceSummary and event.agentActivity aggregate the log" '"summary": {"recentFiles": [], "activeAgents": [], "topChangedFiles": []}, "rate": true, "agents": [], "agentFiles": []' "$el"

# ---- Search (§5.15) ----
sp="$(python3 -I "$root/scripts/searchprobe.py" "$sock" 2>&1 || true)"
check "search.notes serves ranked FTS hits in intentd's NoteMatch shape" '"keys": ["indexed", "matches", "nextToken", "requestId"], "indexed": true, "next": null, "rows": [["Deploy plan", "Deploy plan How we deploy the daemon to hosts.", ["isArchived", "noteId", "preview", "score", "title", "updatedAt", "workspaceArchived", "workspaceId"]]]' "$sp"
check "the last query token also matches as a prefix; the preferred workspace ranks first" '"prefix": ["Deploy plan", "Notes"], "preferred": "Elsewhere"' "$sp"
check "search.notes pages with a keyset nextToken that ends with null" '"walk": ["Deploy plan", "Elsewhere"], "last": null' "$sp"
check "the index follows edits; limit 0 and a query without tokens find nothing" '"afterEdit": ["Deploy plan"], "zero": [], "punct": []' "$sp"
check "search.notes errors follow intentd" '"errors": {"badToken": "search.notes: invalid or mismatched nextToken", "otherSearch": "search.notes: invalid or mismatched nextToken", "negative": "limit must be a nonnegative signed 64-bit integer", "emptyWs": "workspaceId must not be empty", "badArchived": "includeArchived must be a boolean", "noQuery": "Missing required parameter: query"}' "$sp"
check "search.events answers inline up to 25 matches" '"events": {"requestId": "r1", "n": 3, "keys": ["eventId", "preview"]}' "$sp"
check "more matches stream as search:result batches and a search:done, not stored (intentd stores them)" '"streamed": {"inline": [], "results": 33, "done": [{"requestId": "r2", "total": 33, "truncated": false}]}, "notStored": [], "cancel": {"ok": true}' "$sp"

# ---- Settings (§5.12) ----
st="$(python3 -I "$root/scripts/settingsprobe.py" "$sock" "$data" 2>&1 || true)"
check "settings.list serves intentd's 133 definitions with value and origin" '"count": 133, "rev0": 0, "volume": {"type": "number", "min": 0.0, "max": 1.0, "defaultValue": 0.5, "value": 0.5, "origin": "default", "proposable": true}' "$st"
check "a secret is served redacted; host-memory bounds are computed" '"token": {"sensitive": true, "value": "********", "proposable": false}, "memory": {"max": true, "default": true}' "$st"
check "settings.get serves path, value, definition, origin and revision" '"get": ["definition", "origin", "path", "revision", "value"], "getDef": "notifications.volume"' "$st"
check "settings.update writes TOML, SQLite and secret keys, skips retired paths, bumps the revision once" \
  '"applied": [{"path": "notifications.volume", "value": 0.25, "origin": "file"}, {"path": "agents.maxConcurrent", "value": 3.0, "origin": "file"}, {"path": "userRules", "value": {"global": "be brief"}}, {"path": "linear.token", "value": "********"}], "rev": 1, "again": [], "againRev": 1' "$st"
check "TOML keys land in config.toml tables; secrets in .secrets.json; one settings:changed" \
  '"toml": ["[notifications]", "volume = 0.25", "[agents]", "maxConcurrent = 3"], "secretFile": ["linear.token", "server.auth.token"], "events": [["notifications.volume", "agents.maxConcurrent", "userRules", "linear.token"]]' "$st"
check "settings.reset restores the default and clears a secret" '"reset": {"path": "notifications.volume", "value": 0.5, "origin": "default", "revision": 2}, "resetSecret": {"path": "linear.token", "value": null, "revision": 3}' "$st"
check "settings errors follow intentd" '"errors": {"unknown": "unknown setting: nope.nope", "type": "notifications.volume: expected a number", "range": "notifications.volume: must be <= 1", "enum": "logging.level: must be one of [error, warn, info, debug, trace]", "readOnly": "server.auth.token is read-only", "noValue": "change for notifications.volume requires a '"'"'value'"'"'"' "$st"
check "compound model ids, the bare placeholder and fractional days are refused" '"placeholder": "linear.token: the redaction placeholder cannot be stored as a secret (no secret is currently stored for this setting)", "days": "workspace.purgeArchivedAfterDays: expected a whole number of days", "noChanges": "Missing required parameter: changes"}' "$st"

# ---- Workspace model (§5.1) ----
wp="$(python3 -I "$root/scripts/workspaceprobe.py" "$sock" 2>&1 || true)"
check "workspace.get serves intentd's Workspace shape" '"keys": ["id", "title", "branch", "status", "activity", "attention", "createdAt", "updatedAt", "lastActivity", "tags", "skipWorktree", "isRemote", "archived", "taskStats", "agentSummary", "displayStatus"], "status": "Active", "activity": "idle", "attention": "none", "agentSummary": {"count": 0, "agents": [], "agentIds": []}' "$wp"
check "taskStats and displayStatus follow the spec's tasks" '"stats": [{"total": 0, "completed": 0, "inProgress": 0}, {"total": 1, "completed": 0, "inProgress": 1}, {"total": 1, "completed": 1, "inProgress": 0}], "display": ["idle", "idle", "complete"], "lastActivity": true' "$wp"
check "the Chief workspace is synthesized and never listed" '"chief": {"id": "__chief__", "title": "Assistant", "createdAt": "2026-01-01T00:00:00.000Z", "lastActivity": "2026-01-01T00:00:00.000Z", "status": "Active"}, "chiefListed": false' "$wp"
check "workspace.list pages by keyset nextToken" '"page": {"n": 1, "token": true}, "walk": true' "$wp"
check "workspace errors follow intentd" '"errors": {"missing": "Workspace not found", "badToken": "invalid or mismatched nextToken", "badLimit": "limit must be an integer", "badRetired": "includeRetired must be a boolean", "noId": "Missing required parameter: workspaceId"}' "$wp"

# ---- Workspace lifecycle (§5.1) ----
lp="$(python3 -I "$root/scripts/lifecycleprobe.py" "$sock" 2>&1 || true)"
check "workspace.update writes card fields with intentd's normalisation" '"u1": {"title": "Renamed", "statusMessage": "working", "label": "Home", "tags": ["a"], "baseRef": "main", "prStatus": "Open", "prNumber": 7}, "u2": {"statusMessage": null, "statusImageAssetId": null}, "u3": {"prStatus": null, "label": null}' "$lp"
check "workspace:updated carries the normalised changes" '"changes": [{"title": "Renamed", "statusMessage": "working", "label": "Home", "baseRef": "main", "tags": ["a"], "prNumber": 7, "prStatus": "Open"}, {"statusMessage": "", "statusImageAssetId": null, "workDone": false}, {"label": null, "prStatus": null}]' "$lp"
check "archive / unarchive flip status, list filtering, and update delegates lifecycle" '"arch": {"status": "Archived", "archived": true}, "archivedAt": true, "noAggregates": true, "listed": false, "listedAll": true, "unarch": {"status": "Active", "archived": false}, "viaUpdate": "Archived", "back": "Active"' "$lp"
check "each lifecycle flip publishes one workspace:updated" '"lifecycle": [["workspace:updated", ["archived", "archivedAt", "status"]], ["workspace:updated", ["archived", "archivedAt", "status"]], ["workspace:updated", ["archived", "archivedAt", "status"]], ["workspace:updated", ["archived", "archivedAt", "status"]]]' "$lp"
check "markSeen and dismissAttention clear the flag; review_required reads needs_attention" '"seen": "none", "review": "needs_attention", "dismissed": "none", "attentionEvents": [{"workspaceId": "life", "attention": "none"}, {"workspaceId": "life", "attention": "none"}]' "$lp"
check "delete with an undo window, cancelDelete, immediate delete" '"sched": {"scheduled": true, "deleteAt": true}, "pending": true, "cancel": [{"cancelled": true}, {"cancelled": false}], "gone": {"success": true}, "after": "Workspace not found", "delEvents": ["workspace:delete-scheduled", "workspace:delete-cancelled", "workspace:deleted"]' "$lp"
check "workspace.update errors follow intentd" '"errors": {"plainFolder": "invalid params: plainFolder is set only by workspace.create and cannot be changed", "parent": "invalid params: parentWorkspaceId is set only by workspace.create and cannot be changed", "retired": "workspace.update: status \"Retired\" is set only by workspace.retire", "disagree": "workspace.update: `archived` and `status` disagree", "emptyLabel": "workspace.update: `label` must not be empty (pass null to clear it)", "longLabel": "workspace.update: `label` must be at most 64 characters", "badStatus": "invalid params: unknown variant `Gone`, expected one of `Active`, `Inactive`, `Archived`, `Retired`, `Deleted`", "badTitle": "invalid params: invalid type: integer `3`, expected a string", "badDelay": "Invalid parameter: undoDelayMs must be a non-negative integer", "chiefArchiveOpt": "workspace.update: `autoArchiveDisabled` does not apply to the Chief workspace"}' "$lp"

# ---- workspace.create with git worktrees (§5.1) ----
gscratch="$data/git-scratch"; mkdir -p "$gscratch"
gp="$(python3 -I "$root/scripts/gitprobe.py" "$sock" "$INTENTD_WORKSPACES_DIR" "$gscratch" "$data" 2>&1 || true)"
check "a create on a local repo provisions <root>/<id>/<repo-slug> on a prompt-slug branch" '"first": {"id": "login-fix", "branch": "login-fix", "title": "Fix it", "checkoutMode": "worktree", "worktree": true, "onBranch": "login-fix", "baseIsHead": true, "meta": ["intentd", "login-fix", [], [], []]}' "$gp"
check "ids and branches are uniquified; an omitted title is empty" '"second": {"id": "login-fix-2", "branch": "login-fix-2", "title": ""}' "$gp"
check "a remote baseRef is canonicalised and fetched before checkout" '"fetched": {"baseRef": "main", "branch": "feature/x", "baseIsRemoteTip": true, "worktreeHead": true}' "$gp"
check "an unresolvable baseRef is base-ref-unresolvable" '"unresolvable": [-32602, "invalid params: cannot resolve base ref '"'"'nope'"'"'", {"code": "base-ref-unresolvable", "baseRef": "nope"}]' "$gp"
check "a branch checked out elsewhere is refused, leaving no folder behind" '"checkedOut": [-32602, "invalid params: branch '"'"'feature/x'"'"' is already checked out in another worktree; choose a different branch or remove the conflicting worktree", {"code": "invalid-params"}], "noLeftover": true' "$gp"
check "a failed base fetch is base-refresh-failed with a category" '"refresh": [-32603, "Couldn'"'"'t update main from origin: fatal: '"'"'<scratch>/missing.git'"'"' does not appear to be a git repository", {"code": "base-refresh-failed", "category": "repo-not-found", "baseRef": "main", "remote": "origin"}, true]' "$gp"
check "skipBaseRefresh starts from the last-fetched remote branch" '"skipped": {"baseIsLastFetched": true, "checkoutMode": "worktree"}' "$gp"
check "deleted ids are never reused; no repository means no worktree" '"plain": {"id": "login-fix-3", "branch": "login-fix", "noWorktree": true}' "$gp"
check "delete removes the worktree, the generated branch and the folder, and keeps a named branch" '"cleaned": {"dirGone": true, "branchGone": true, "worktreeUnlisted": true, "explicitBranchKept": true}' "$gp"
check "git.status serves intentd's GitStatus shape" '"status": {"keys": ["branch", "ahead", "behind", "diverged", "files", "hasUncommittedChanges", "hasUntrackedFiles", "hasUpstream"], "branch": "login-fix", "files": [{"path": "new.txt", "status": "?", "staged": false}, {"path": "staged.txt", "status": "A", "staged": true}], "flags": [true, true], "upstream": [false, false]' "$gp"
check "git.changes is the bare file list; empty fallbacks and errors follow intentd" '"changes": [{"path": "new.txt", "status": "?", "staged": false}, {"path": "staged.txt", "status": "A", "staged": true}], "unknownWs": {"branch": "", "ahead": 0, "behind": 0, "diverged": false, "files": [], "hasUncommittedChanges": false, "hasUntrackedFiles": false, "hasUpstream": false}, "noRepo": [], "badRoot": [-32602, "invalid params: Unknown git root: wgr-x", {"code": "invalid-params"}], "noWs": [-32602, "workspaceId is required", {"code": "invalid-params"}]' "$gp"
check "git.getBranches sorts default, current, then by name" '"local": {"branches": ["main", "feature/x", "from-cache", "login-fix"], "remoteBranches": [], "currentBranch": "main", "defaultBranch": "main"}, "remote": {"branches": ["main", "feature/x", "from-cache", "login-fix"], "remoteBranches": ["origin/zeta", "origin/alpha"], "currentBranch": "main", "defaultBranch": "zeta"}' "$gp"
check "git.branchStatus and git.getRemoteUrl read the path's repository" '"status": {"branch": "login-fix", "currentBranch": "login-fix", "isCurrentBranch": true, "ahead": 0, "behind": 0, "hasUncommittedChanges": true}, "behind": {"branch": "main", "currentBranch": "main", "isCurrentBranch": true, "ahead": 0, "behind": 1, "hasUncommittedChanges": false}, "url": "<scratch>/missing.git", "noRemote": {"url": null}' "$gp"
check "path-based branch reads validate the path like intentd" '"errors": [[-32602, "Repository path does not exist: <scratch>/nope", {"code": "invalid-params"}], [-32602, "Path is not a git repository: <scratch>", {"code": "invalid-params"}], [-32602, "Missing required parameter: repoPath", {"code": "invalid-params"}], [-32602, "invalid params: Unknown git root: wgr-1", {"code": "invalid-params"}], [-32602, "not found: workspace ghost", {"code": "not-found"}]]' "$gp"
check "git.stage / git.unstage / git.discard change the index and worktree and echo the paths" '"stage": {"csv": {"ok": true, "paths": ["new.txt", "README.md"]}, "afterStage": ["A  README.md", "A  new.txt", "A  staged.txt"], "unstage": {"ok": true, "paths": ["new.txt"]}, "afterUnstage": ["A  README.md", "A  staged.txt", "?? new.txt"], "discard": {"ok": true, "paths": ["README.md", "new.txt"]}, "afterDiscard": ["A  README.md", "A  staged.txt"]' "$gp"
check "stage-all, empty, escaping and unmatched paths fail like intentd" '"errors": [[-32603, "Internal error", "Staging all files is not allowed. Please specify individual file paths to stage. Use git_status to see which files you have modified, then stage only those specific files."], [-32603, "Internal error", "Staging all files is not allowed. Please specify individual file paths to stage. Use git_status to see which files you have modified, then stage only those specific files."], [-32603, "Internal error", "No file paths provided. Please specify at least one file path to stage."], [-32603, "Internal error", "Discarding all files is not allowed. Please specify individual file paths to discard."], [-32603, "Internal error", "No file paths provided. Please specify at least one file path to discard."], [-32602, "invalid params: Path escapes the worktree: ../x", {"code": "invalid-params"}], [-32603, "Internal error", "fatal: pathspec '"'"'nope.txt'"'"' did not match any files"], [-32602, "Missing required parameter: paths", {"code": "invalid-params"}], [-32603, "Internal error", "Failed to stage files: not found: workspace ghost"], [-32603, "Internal error", "Failed to discard changes: workspace has no worktree"]]' "$gp"
check "git.commits pages the first-parent history with trailers and an offset token" '"page1": [{"author": "e2e", "email": "e2e@example.com", "message": "fix: second"}, {"author": "e2e", "email": "e2e@example.com", "message": "feat: add files", "agentId": "agent-1", "linkedNoteId": "note-9"}], "shaIsPrefix": true, "dateZ": true, "token": "eyJvIjoyfQ", "page2": ["one"], "page2Token": null' "$gp"
check "git.commitDetails reads one commit; unknown hashes and workspaces degrade like intentd" '"details": {"commitHash": true, "author": "e2e", "authorEmail": "e2e@example.com", "date": null, "message": "feat: add files", "files": ["README.md", "staged.txt"], "fileDetails": [{"path": "README.md", "additions": 1, "deletions": 0}, {"path": "staged.txt", "additions": 1, "deletions": 0}]}, "unknown": {"commitHash": "nope", "author": "", "authorEmail": "", "date": "", "message": "", "files": [], "fileDetails": []}, "noRepo": {"items": [], "nextToken": null}, "badToken": 3, "noHash": [-32602, "Missing required parameter: commitHash", {"code": "invalid-params"}]' "$gp"
check "git.showFile reads a ref, the index and absolute paths; missing paths are empty" '"showFile": {"head": {"content": "s\nmore\nlines\n"}, "prev": {"content": "s\n"}, "index": {"content": "idx\u00e9\n"}, "missing": {"content": ""}, "tree": {"content": ""}, "dir": {"content": ""}' "$gp"
check "git.showFile errors and bounded reads follow intentd" '"badRef": [-32603, "Internal error", "revspec '"'"'nope'"'"' not found"], "bounded": {"content": "s\nmore\nlines\n", "truncated": false, "totalBytes": 13}, "badMax": [-32602, "maxBytes must be a positive integer", {"code": "invalid-params"}], "noRef": [-32602, "Missing required parameter: ref", {"code": "invalid-params"}], "noRepo": {"content": ""}' "$gp"
check "git.numstat counts staged, unstaged, HEAD-to-worktree and branch-base changes" '"numstat": {"staged": [{"filePath": "sub/x.txt", "additions": 1, "deletions": 0}], "unstaged": [{"filePath": "staged.txt", "additions": 2, "deletions": 0}], "all": [{"filePath": "staged.txt", "additions": 2, "deletions": 0}, {"filePath": "sub/x.txt", "additions": 1, "deletions": 0}], "paths": [{"filePath": "staged.txt", "additions": 2, "deletions": 0}], "base": [{"filePath": "README.md", "additions": 1, "deletions": 0}, {"filePath": "staged.txt", "additions": 3, "deletions": 0}], "baseSha": [{"filePath": "README.md", "additions": 1, "deletions": 0}, {"filePath": "staged.txt", "additions": 1, "deletions": 0}], "noBase": [], "noRepo": [], "ghost": []}' "$gp"
check "git.diffs serves libgit2-shaped hunks with the no-newline marker; staged and commit diffs" '"one": [{"path": "eof.txt", "hunks": [{"oldStart": 0, "oldLines": 0, "newStart": 1, "newLines": 2, "lines": [{"type": "Addition", "content": "a\n", "newNumber": 1}, {"type": "Addition", "content": "b", "newNumber": 2}, {"type": "Context", "content": "\n\\ No newline at end of file\n", "newNumber": 2}]}]}, {"path": "staged.txt", "hunks": [{"oldStart": 1, "oldLines": 3, "newStart": 1, "newLines": 5, "lines": [{"type": "Context", "content": "s\n", "oldNumber": 1, "newNumber": 1}, {"type": "Context", "content": "more\n", "oldNumber": 2, "newNumber": 2}, {"type": "Context", "content": "lines\n", "oldNumber": 3, "newNumber": 3}, {"type": "Addition", "content": "x\n", "newNumber": 4}, {"type": "Addition", "content": "y\n", "newNumber": 5}]}]}], "stagedPaths": ["sub/x.txt"], "commitPaths": ["README.md", "staged.txt"]' "$gp"
check "git.diffs packs under maxBytes: fileTooLarge rows, nextToken pages, every file once" '"pages": 3, "allUnderBudget": true, "eachFileOnce": true, "bigTooLarge": true, "someWhole": true' "$gp"
check "git.branchDiff serves whole contents, and truncated rows carry oldRef / newRef" '"branchDiff": [{"file": "f000-nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn.txt", "chunks": [], "oldContent": 0, "newContent": 5}, {"file": "mid0.txt", "chunks": [], "oldContent": 0, "newContent": 25000}], "branchTruncated": [["chunks", "file", "newContent", "newRef", "oldContent", "oldRef", "truncated", "truncatedReason"]]' "$gp"
check "diff errors follow intentd" '"errors": [[-32602, "`paths` must be an array of strings", {"code": "invalid-params"}], [-32602, "invalid params: git.diffs: invalid nextToken", {"code": "invalid-params"}], [-32602, "maxBytes must be a positive integer", {"code": "invalid-params"}], [-32602, "git.branchDiff requires baseRef or baseCommitSha", {"code": "invalid-params"}], [-32602, "invalid params: git.branchDiff: invalid nextToken", {"code": "invalid-params"}]]' "$gp"
check "git.agentCommit commits explicit files path-limited and cleans the message; a missing identity is libgit2's error" '"noIdentity": [-32603, "Internal error", "config value '"'"'user.name'"'"' was not found"], "first": {"ok": true, "files": ["eof.txt"], "fileCount": 1}, "afterFirst": {"status": ["M staged.txt", "A  sub/x.txt"], "message": "add eof\n\nbody", "author": "Probe <probe@example.com>"}' "$gp"
check "a user-requested git.agentCommit commits the index; errors follow intentd" '"checkpoint": {"ok": true, "files": ["sub/x.txt"], "fileCount": 1}, "afterCheckpoint": ["M staged.txt"], "hashIsHead": true, "errors": [[-32603, "Internal error", "No staged changes found to commit"], [-32603, "Internal error", "Agent-initiated commit without an agentId cannot be attributed: pass an explicit `files` list"], [-32603, "Internal error", "fatal: pathspec '"'"'nope.txt'"'"' did not match any files"], [-32603, "Internal error", "nothing to commit, working tree clean"], [-32602, "Missing required parameter: message", {"code": "invalid-params"}]]' "$gp"
check "git.createBranch / checkoutBranch / renameBranch and removeLockFile follow intentd" '"create": {"ok": true, "branch": "side"}, "head1": "packing", "exists": [-32603, "Internal error", "failed to write reference '"'"'refs/heads/side'"'"': a reference with that name already exists."], "bad": [-32603, "Internal error", "the given reference name '"'"'refs/heads/a..b'"'"' is not valid"], "blank": [-32602, "invalid params: branchName is required", {"code": "invalid-params"}], "lock": {"ok": true, "removed": true}, "lockAgain": {"ok": true, "removed": false}, "checkout": {"ok": true, "branch": "side"}, "head2": "side", "missing": [-32603, "Internal error", "revspec '"'"'refs/heads/nope'"'"' not found"]' "$gp"
check "git.checkMergeConflicts and renames" '"conflict": {"hasConflicts": false, "conflictedFiles": [], "targetBranch": "packing", "currentBranch": "side"}, "clean": {"hasConflicts": false, "conflictedFiles": [], "targetBranch": "side", "currentBranch": "side"}, "rename": {"ok": true, "oldBranch": "side", "newBranch": "side2"}, "head3": "side2", "renameMissing": [-32603, "Internal error", "cannot locate local branch '"'"'ghost'"'"'"], "renameSame": {"ok": true, "oldBranch": "x", "newBranch": "x"}, "noTarget": {"hasConflicts": false, "conflictedFiles": [], "targetBranch": "main", "currentBranch": "side2"}' "$gp"
check "git.push / git.fetch push and fetch the branch; a stale push is refused with libgit2's message" '"push": {"ok": true, "branch": "pushme", "pushedSha": true}, "remoteHas": true, "rejected": [-32603, "Internal error", "cannot push because a reference that you are trying to update on the remote contains commits that are not present locally."], "fetch": {"ok": true}, "tracking": true' "$gp"
check "git.pull rebases with auto-stash, skips changes already upstream (intentd bug #21), and reports failures as ok:false" '"pull": {"ok": true}, "afterPull": {"log": ["p3", "p2", "p1"], "dirtyKept": true, "stashes": ""}, "alreadyUpstream": {"ok": true}, "afterDup": ["p3", "dup upstream"], "otherBranch": {"ok": true}, "missingRemote": {"ok": false, "error": "git fetch failed: fatal: couldn'"'"'t find remote ref refs/heads/nope"}, "blank": [-32602, "branchName is required", {"code": "invalid-params"}], "missingWs": [-32603, "Internal error", "Failed to push: not found: workspace ghost"]' "$gp"
check "git.clone acks at once and streams git:clone:progress then one git:clone:done" '"clone": {"ack": {"requestId": "clone-1", "targetPath": "<scratch>/clones/origin"}, "phases": ["starting", "complete"], "progressKeys": ["message", "percent", "phase", "requestId"], "done": [{"requestId": "clone-1", "ok": true}], "cloned": true' "$gp"
check "a failed clone reports the redacted git error; clone params follow intentd" '"failed": [{"requestId": "clone-2", "ok": false, "error": "git clone failed (exit status: 128): fatal: repository '"'"'<scratch>/missing.git'"'"' does not exist"}], "badAck": "clone-2", "errors": [[-32603, "Internal error", "target already exists: <scratch>/clones/origin"], [-32602, "invalid params: url is required", {"code": "invalid-params"}], [-32602, "invalid params: targetName must be a single path segment", {"code": "invalid-params"}], [-32602, "Missing required parameter: parentDir", {"code": "invalid-params"}]]' "$gp"
check "gitRoot.list serves registered roots with a live branch; gitRootId scopes reads to its own workspace" '"gitRoots": {"empty": {"gitRoots": []}, "listed": [{"id": "wgr-seeded", "workspaceId": "login-fix", "path": "<scratch>/pp", "source": "agent", "repoName": "pp", "registeredByAgentIds": ["agent-1"], "createdAt": "2026-01-01T00:00:00.000Z", "updatedAt": "2026-01-01T00:00:00.000Z", "branch": "main"}], "scopedStatus": "main", "scopedCommits": ["two"], "foreign": [-32602, "invalid params: Unknown git root: wgr-seeded", {"code": "invalid-params"}], "missingWs": [-32602, "not found: workspace ghost", {"code": "not-found"}]}' "$gp"
check "workspace.retire removes the checkout and keeps the branch; unarchive revives a fresh checkout" '"retire": {"retired": {"status": "Retired", "archived": true, "statusMessage": "Workspace folder purged to free disk space."}, "retiredAt": true, "checkoutGone": true, "dirGone": true, "branchKept": true, "again": "Retired", "revived": {"status": "Active", "archived": false, "branch": "retireme-2", "statusMessage": null}, "checkoutBack": "retireme-2"' "$gp"
check "retire refusals and workspace.restore follow intentd" '"chief": [-32602, "invalid params: cannot retire the chief workspace", {"code": "invalid-params"}], "noRepo": [-32602, "workspace <id> cannot be retired: only git worktree workspaces can retire", {"code": "retire-unsupported"}], "pendingDelete": [-32602, "invalid params: workspace <id> has a pending delete; cancel it before retiring", {"code": "invalid-params"}], "restore": "Active", "missing": [-32602, "Workspace not found", {"code": "not-found"}]' "$gp"
check "create errors follow intentd" '"errors": {"parent": [-32602, "invalid params: parent workspace ghost not found", {"code": "parent-workspace-not-found", "parentWorkspaceId": "ghost"}], "blankParent": [-32602, "invalid params: parentWorkspaceId must be a non-blank string", {"code": "invalid-params"}], "badTitle": [-32602, "invalid params: invalid type: integer `3`, expected a string", {"code": "invalid-params"}], "remoteNoWorktree": true}' "$gp"

# ---- file.* (§5.9) ----
fscratch="$data/file-scratch"; mkdir -p "$fscratch"
fp="$(python3 -I "$root/scripts/fileprobe.py" "$sock" "$fscratch" 2>&1 || true)"
check "file.write / read / readChunk / maxBytes follow intentd (UTF-16 size, base64 windows)" '"write": {"ok": true, "path": "dir/a.txt", "size": 9}, "read": "h\u00e9llo \ud83d\ude00\n", "readAbs": "h\u00e9llo \ud83d\ude00\n", "bounded": {"content": "h\u00e9llo \ud83d\ude00\n", "truncated": false, "totalBytes": 12}, "chunk": {"content": "/kE=", "bytesRead": 2, "size": 3}, "chunkPast": {"content": "", "bytesRead": 0, "size": 3}' "$fp"
check "file.list / tree / exists / stat / mkdir / rename / delete follow intentd" '"list": [{"name": "a.txt", "type": "file"}], "tree": [{"path": "dir/a.txt", "name": "a.txt", "isDirectory": false}], "exists": [{"exists": true, "isFile": false, "isDirectory": true}, {"exists": true, "isFile": true, "isDirectory": false}, {"exists": false, "isFile": false, "isDirectory": false}], "stat": {"size": 12, "isFile": true, "isDirectory": false, "isSymlink": false}, "statPermissions": true, "statMtime": true, "statLink": true, "mkdir": [{"ok": true, "path": "new/deep", "created": true}, {"ok": true, "path": "new/deep", "existed": true}, [-32603, "Internal error", "Path exists but is not a directory: dir/a.txt"]], "rename": {"ok": true, "oldPath": "dir/a.txt", "newPath": "moved/b.txt", "renamed": true, "isDirectory": false}, "renameErrors": [[-32603, "Internal error", "Source file not found: nope"], [-32603, "Internal error", "Destination already exists: bin.dat"]], "delete": [{"ok": true, "path": "moved/b.txt", "deleted": true}, [-32603, "Internal error", "File not found: moved/b.txt"], [-32603, "Internal error", "Cannot delete directory with this method: new"]]' "$fp"
check "file paths stay inside the workspace (traversal, absolute, symlink escape); I/O errors carry Rust's text" '"errors": {"traversal": [-32603, "Internal error", "Access denied: path outside workspace"], "absoluteOutside": [-32603, "Internal error", "Access denied: path outside workspace"], "symlinkEscape": [-32603, "Internal error", "Access denied: path outside workspace"], "missing": [-32603, "Internal error", "No such file or directory (os error 2)"], "directory": [-32603, "Internal error", "Is a directory (os error 21)"], "notUtf8": [-32603, "Internal error", "stream did not contain valid UTF-8"]' "$fp"
check "file.readChunk limits and the Assistant workspace's own file root" '"chunkZero": [-32602, "invalid params: length must be positive", {"code": "invalid-params"}], "chunkBig": [-32602, "invalid params: length of 16777217 bytes exceeds the 16777216 byte cap", {"code": "invalid-params"}], "noPath": [-32602, "Missing required parameter: path", {"code": "invalid-params"}], "unknownWs": [-32603, "Internal error", "Access denied: path outside workspace"], "badRoot": [-32602, "invalid params: Unknown git root: wgr-nope", {"code": "invalid-params"}]}' "$fp"
check "the Assistant workspace has its own file root" '"chief": [{"ok": true, "path": "notes.md", "size": 2}, "hi"]' "$fp"
check "git.showFileChunk windows the git.showFile blob; fallbacks are an empty blob" '"showFileChunk": {"window": {"content": "ZWxs", "bytesRead": 3, "size": 5}, "past": {"content": "", "bytesRead": 0, "size": 5}, "missingPath": {"content": "", "bytesRead": 0, "size": 0}, "unknownWs": {"content": "", "bytesRead": 0, "size": 0}, "zero": [-32602, "invalid params: length must be positive", {"code": "invalid-params"}], "noRef": [-32602, "Missing required parameter: ref", {"code": "invalid-params"}], "negative": [-32602, "Missing required parameter: offset", {"code": "invalid-params"}]}' "$fp"

# ---- repoConfig.* (.intent/config.json) ----
cscratch="$data/repoconfig-scratch"; mkdir -p "$cscratch"
rcp="$(python3 -I "$root/scripts/repoconfigprobe.py" "$sock" "$cscratch" 2>&1 || true)"
check "repoConfig.get / has before a config exists; ensureDir writes intentd's .gitignore" '"before": [{"exists": false}, {"config": {}}], "ensureDir": {"ok": true}, "gitignore": "# Intent workspace config directory\n# Only config.json is tracked in git \u2014 everything else is local\n*\n!.gitignore\n!config.json\n", "hasAfterEnsure": {"exists": false}' "$rcp"
check "repoConfig.save orders known fields then sorted unknown keys, keeps unknown script keys (intentd bug #23) and exact floats (bug #22)" '"save": {"config": {"branchPrefix": "feat/", "scripts": [{"name": "dev", "command": "npm run dev", "mode": "service", "env": {"A": "2", "Z": "1"}, "custom": true}], "alpha": {"b": 1, "a": 2}, "big": 2.5e+20, "f": 927.7819145739209, "zeta": 1}}' "$rcp"
check "repoConfig.save writes pretty JSON with a trailing newline" '"file": "{\n  \"branchPrefix\": \"feat/\",\n  \"scripts\": [\n    {\n      \"name\": \"dev\",\n      \"command\": \"npm run dev\",\n      \"mode\": \"service\",\n      \"env\": {\n        \"A\": \"2\",\n        \"Z\": \"1\"\n      },\n      \"custom\": true\n    }\n  ],\n  \"alpha\": {\n    \"b\": 1,\n    \"a\": 2\n  },\n  \"big\": 2.5e+20,\n  \"f\": 927.7819145739209,\n  \"zeta\": 1\n}\n"' "$rcp"
check "repoConfig.save merges: null clears, absent keys stay; a schema-invalid file reads as empty" '"merge": {"config": {"instructions": "x", "scripts": [{"name": "dev", "command": "npm run dev", "mode": "service", "env": {"A": "2", "Z": "1"}, "custom": true}], "alpha": {"b": 1, "a": 2}, "big": 2.5e+20, "f": 927.7819145739209}}, "get": {"config": {"instructions": "x", "scripts": [{"name": "dev", "command": "npm run dev", "mode": "service", "env": {"A": "2", "Z": "1"}, "custom": true}], "alpha": {"b": 1, "a": 2}, "big": 2.5e+20, "f": 927.7819145739209}}, "has": {"exists": true}, "invalidFile": [{"config": {}}, {"config": {"setupScript": "s"}}]' "$rcp"
check "repoConfig errors follow intentd (serde texts, validation before the workspace lookup)" '"errors": {"noWorkspace": [-32602, "Missing required parameter: workspaceId", {"code": "invalid-params"}], "noConfig": [-32602, "Missing required parameter: config", {"code": "invalid-params"}], "notObject": [-32602, "invalid config: expected a JSON object", {"code": "invalid-params"}], "badType": [-32602, "invalid config: invalid type: integer `5`, expected a string", {"code": "invalid-params"}], "badString": [-32602, "invalid config: invalid type: string \"\\u{ad}\\t\", expected struct RepoScript", {"code": "invalid-params"}], "badFloat": [-32602, "invalid config: invalid type: floating point `1e+21`, expected a string", {"code": "invalid-params"}], "missingField": [-32602, "invalid config: missing field `command`", {"code": "invalid-params"}], "badVariant": [-32602, "invalid config: unknown variant `x`, expected `service` or `command`", {"code": "invalid-params"}], "unknownWs": [-32602, "Workspace not found", {"code": "not-found"}], "unknownWsBadConfig": [-32602, "invalid config: invalid type: integer `5`, expected a string", {"code": "invalid-params"}]' "$rcp"

# ---- rules.* (§5.21) ----
rscratch="$data/rules-scratch"; mkdir -p "$rscratch"
rlp="$(python3 -I "$root/scripts/rulesprobe.py" "$sock" "$rscratch" 2>&1 || true)"
check "rules.list / get start empty; rules.update stores an override, replies unpaged and bumps the settings revision" '"empty": [{"rules": {"rules": []}, "nextToken": null}, {"enabled": false, "content": "", "updatedAt": 0}], "update": {"keys": ["rules"], "rules": [{"ruleType": "base-system-prompt", "source": "user-override", "content": "Be brief.", "enabled": true, "editable": true}], "workspaceId": "global", "updatedAt": true}, "revisionBumped": true' "$rlp"
check "rules.update keeps the prior enabled flag; the 50,000 cap counts characters, not UTF-8 bytes (intentd bug #25)" '"keepsDisabled": [false, false], "cjk": "cjk"' "$rlp"
check "rules.list adds workspace rule files in intentd order; a page-sized body is omitted with serde's swap-remove order" '"workspaceList": {"workspaceId": true, "nextToken": null, "rows": [["base-system-prompt", "user-override", "", "Again", null, null, ["ruleType", "source", "content", "enabled", "updatedAt", "editable"]], ["cjk", "user-override", "", "\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5\u65e5", null, null, ["ruleType", "source", "content", "enabled", "updatedAt", "editable"]], ["workspace", "CLAUDE.md", "<wt>/CLAUDE.md", "claude rules\n", null, null, ["ruleType", "source", "path", "content", "enabled", "updatedAt", "editable"]], ["workspace", "AGENTS.md", "<wt>/AGENTS.md", "", true, 500000, ["ruleType", "source", "path", "editable", "enabled", "updatedAt", "contentOmitted", "contentBytes"]], ["workspace", ".intent/rules/a.md", "<wt>/.intent/rules/a.md", "a", null, null, ["ruleType", "source", "path", "content", "enabled", "updatedAt", "editable"]], ["workspace", ".intent/rules/b.md", "<wt>/.intent/rules/b.md", "b", null, null, ["ruleType", "source", "path", "content", "enabled", "updatedAt", "editable"]]]}' "$rlp"
check "rules.list pages with scoped plain-JSON tokens; rules errors follow intentd" '"paging": ["{\"version\":1,\"scope\":\"rules.list:global\",\"offset\":1}", ["base-system-prompt"], null, ["cjk"], "{\"version\":1,\"scope\":\"rules.list:global\",\"offset\":1}", ["base-system-prompt"]], "errors": {"badToken": [-32602, "invalid or mismatched nextToken for rules.list:global", {"code": "invalid-params"}], "otherScope": "invalid or mismatched nextToken for rules.list:<ws>", "noWorkspace": [-32602, "workspaceId is required", {"code": "invalid-params"}], "noRuleType": [-32602, "Missing required parameter: ruleType", {"code": "invalid-params"}], "noContent": [-32602, "Missing required parameter: content", {"code": "invalid-params"}], "blankType": [-32602, "ruleType must not be empty", {"code": "invalid-params"}], "tooLong": [-32602, "rule content exceeds 50000 characters", {"code": "invalid-params"}]}' "$rlp"

# ---- repo.list / repo.remove (known repositories) ----
kscratch="$data/repo-scratch"; mkdir -p "$kscratch"
kp="$(python3 -I "$root/scripts/repoprobe.py" "$sock" "$kscratch" "$data" 2>&1 || true)"
check "workspace.create registers its repository; the first repo.list sync drops checkouts under the workspaces root" '"registered": [{"path": "<scratch>/known", "name": "known", "addedAt": true, "lastUsedAt": true}], "staleSwept": [true]' "$kp"
check "a second create keeps addedAt and bumps lastUsedAt; repo.remove follows intentd" '"reused": [1, true, true], "remove": [{"removed": true}, {"removed": false}, []], "errors": {"noPath": [-32602, "Missing required parameter: path", {"code": "invalid-params"}], "badPath": [-32602, "Missing required parameter: path", {"code": "invalid-params"}]}' "$kp"

# ---- attachments (§5.9) ----
ascratch="$data/attach-scratch"; mkdir -p "$ascratch"
ap="$(python3 -I "$root/scripts/attachprobe.py" "$sock" "$ascratch" 2>&1 || true)"
check "file.placeAttachment places under .intent/attachments with collision-safe names and registers each file" '"place": [{"ok": true, "path": ".intent/attachments/notes.txt", "fileName": "notes.txt", "size": 5, "attachmentId": true, "uploadedAt": true, "mimeType": "text/plain"}, {"ok": true, "path": ".intent/attachments/notes-2.txt", "fileName": "notes-2.txt", "size": 5, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/x.md", "fileName": "x.md", "size": 2, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/.env", "fileName": ".env", "size": 1, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/.env-2", "fileName": ".env-2", "size": 1, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/report.tar.gz", "fileName": "report.tar.gz", "size": 1, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/report.tar-2.gz", "fileName": "report.tar-2.gz", "size": 1, "attachmentId": true, "uploadedAt": true}], "onDisk": "hello", "marker": "*\n", "intentGitignore": true, "copy": {"ok": true, "path": ".intent/attachments/copy.bin", "fileName": "copy.bin", "size": 3, "attachmentId": true, "uploadedAt": true}' "$ap"
check "file.placeAttachment errors follow intentd" '"placeErrors": {"relative": [-32602, "invalid params: sourcePath must be absolute: rel/x", {"code": "invalid-params"}], "directory": [-32602, "invalid params: sourcePath is a directory \u2014 only individual files can be attached: <scratch>", {"code": "invalid-params"}], "missing": [-32602, "invalid params: sourcePath does not exist: /nonexistent/x", {"code": "invalid-params"}], "both": [-32602, "invalid params: exactly one of data or sourcePath is required", {"code": "invalid-params"}], "neither": [-32602, "invalid params: exactly one of data or sourcePath is required", {"code": "invalid-params"}], "badBase64": [-32602, "invalid params: invalid base64 attachment data: Invalid symbol 33, offset 0.", {"code": "invalid-params"}], "dotdot": [-32602, "invalid params: invalid attachment fileName: \"..\"", {"code": "invalid-params"}], "noFileName": [-32602, "Missing required parameter: fileName", {"code": "invalid-params"}], "keyNotString": [-32602, "idempotencyKey must be a string", {"code": "invalid-params"}], "keySpaces": [-32602, "invalid params: idempotencyKey must be a non-empty string without surrounding whitespace", {"code": "invalid-params"}], "keyLong": [-32602, "invalid params: idempotencyKey exceeds 128 characters", {"code": "invalid-params"}]}' "$ap"
check "an idempotency key replays the original placement and refuses a different payload" '"keyed": [{"ok": true, "path": ".intent/attachments/keyed.txt", "fileName": "keyed.txt", "size": 3, "attachmentId": true, "uploadedAt": true}, {"ok": true, "path": ".intent/attachments/keyed.txt", "fileName": "keyed.txt", "size": 3, "attachmentId": true, "uploadedAt": true, "replayed": true}, true, [-32602, "invalid params: idempotencyKey already used with a different payload", {"code": "invalid-params"}]]' "$ap"
check "file.getAttachmentInfo reports exists from the disk, by id or by key" '"info": [{"attachmentId": true, "fileName": "notes.txt", "size": 5, "uploadedAt": true, "path": ".intent/attachments/notes.txt", "exists": true, "mimeType": "text/plain"}, false, {"attachmentId": true, "fileName": "keyed.txt", "size": 3, "uploadedAt": true, "path": ".intent/attachments/keyed.txt", "exists": true}, [-32602, "not found: unknown attachment id: nope", {"code": "not-found"}], [-32602, "invalid params: unknown idempotency key: k9", {"code": "invalid-params"}], [-32602, "exactly one of attachmentId or idempotencyKey (with workspaceId) is required", {"code": "invalid-params"}], [-32602, "exactly one of attachmentId or idempotencyKey (with workspaceId) is required", {"code": "invalid-params"}]]' "$ap"
check "file.attachmentUpload stages chunks by seq, commits a verified file and refuses gaps or a wrong checksum" '"upload": [{"uploadId": true, "maxChunkBytes": 16777216}, [-32602, "invalid params: attachment incomplete: received 0 of 10 declared bytes", {"code": "invalid-params"}], {"uploadId": true, "seq": 1, "receivedBytes": 5}, [-32602, "invalid params: received 11 bytes exceed the declared attachment size 10", {"code": "invalid-params"}], [-32602, "invalid params: chunk data is empty", {"code": "invalid-params"}], {"uploadId": true, "seq": 0, "receivedBytes": 10}, {"ok": true, "path": ".intent/attachments/big.bin", "fileName": "big.bin", "size": 10, "attachmentId": true, "uploadedAt": true, "mimeType": "application/x"}, [-32602, "not found: no attachment upload in progress: <upload>", {"code": "not-found"}]], "uploaded": "0123456789", "gaps": [[-32602, "invalid params: chunk sequence has gaps: got seqs [0, 2], expected contiguous from 0", {"code": "invalid-params"}], {"uploadId": true, "aborted": true}, {"uploadId": true, "aborted": false}], "mismatch": [[-32602, "invalid params: attachment checksum mismatch: expected sha256 0000000000000000000000000000000000000000000000000000000000000000, got 4a60bf7d4bc1e485744cf7e8d0860524752fca1ce42331be7c439fd23043f151", {"code": "invalid-params"}], {"uploadId": true, "aborted": true}]' "$ap"
check "a keyed upload begin replays a live session, and after commit points to file.getAttachmentInfo" '"keyedUpload": [{"uploadId": true, "maxChunkBytes": 16777216, "replayed": true}, true, [-32602, "invalid params: idempotencyKey already used with a different payload", {"code": "invalid-params"}], {"ok": true, "path": ".intent/attachments/k.bin", "fileName": "k.bin", "size": 3, "attachmentId": true, "uploadedAt": true}, [-32602, "invalid params: idempotencyKey \"up1\" already committed; look it up via file.getAttachmentInfo { workspaceId, idempotencyKey }", {"code": "invalid-params"}], {"attachmentId": true, "fileName": "k.bin", "size": 3, "uploadedAt": true, "path": ".intent/attachments/k.bin", "exists": true}]' "$ap"
check "upload sessions are capped per workspace; begin errors follow intentd" '"sessionCap": [[-32602, "invalid params: workspace <ws> already has 4 attachment uploads in progress (max 4) \u2014 commit or abort one before beginning another", {"code": "invalid-params"}]], "beginErrors": {"zero": [-32602, "invalid params: sizeBytes must be positive", {"code": "invalid-params"}], "tooBig": [-32602, "invalid params: sizeBytes 1073741825 exceeds the 1073741824 byte attachment cap", {"code": "invalid-params"}], "badSha": [-32602, "invalid params: sha256 must be 64 hex characters", {"code": "invalid-params"}], "blankName": [-32602, "invalid params: fileName must not be empty", {"code": "invalid-params"}], "dotdot": [-32602, "invalid params: invalid attachment fileName: \"a/..\"", {"code": "invalid-params"}], "unknownWs": [-32602, "not found: unknown workspace: ghost", {"code": "not-found"}], "appPackage": [-32603, "unsupported: app-package uploads are not available in this daemon yet", null], "badPurpose": [-32602, "purpose must be \"attachment\" or \"app-package\"", {"code": "invalid-params"}], "unknownUpload": [-32602, "not found: no attachment upload in progress: upload-x", {"code": "not-found"}]}' "$ap"

# ---- plain-folder workspaces (§5.1) ----
pscratch="$data/plain-scratch"; mkdir -p "$pscratch"
pp="$(python3 -I "$root/scripts/plainprobe.py" "$sock" "$pscratch" 2>&1 || true)"
check "workspace.create plainFolder works in an existing folder: no branch, no worktree, canonical path, file root is the folder" '"existing": {"plainFolder": true, "branch": "", "repositoryPath": "<scratch>/notes", "worktreePath": null, "path": null, "baseRef": null, "baseCommitSha": null}, "fileWrite": {"ok": true, "path": "new.md", "size": 1}, "inFolder": true, "retire": [-32602, "workspace.retire is not available in plain-folder workspaces", {"code": "retire-unsupported", "plainFolder": true}]' "$pp"
check "a plain folder that does not exist is created without .git; workspace.delete keeps the folder and its files" '"new": ["<scratch>/fresh", true, false], "delete": {"success": true}, "keptAfterDelete": ["keep.txt", "new.md"]' "$pp"
check "plain-folder shape and path rejections follow intentd (reason, path, repositoryRoot)" '"errors": {"branch": [-32602, "invalid params: branch cannot be combined with plainFolder: plain-folder workspaces have no git repository", {"code": "invalid-params"}], "githubUrl": [-32602, "invalid params: githubUrl cannot be combined with plainFolder: plain-folder workspaces have no git repository", {"code": "invalid-params"}], "isNewRepo": [-32602, "invalid params: isNewRepo cannot be combined with plainFolder: plain-folder workspaces have no git repository", {"code": "invalid-params"}], "prLink": [-32602, "invalid params: contextLinks: a pull-request link cannot be combined with plainFolder", {"code": "invalid-params"}], "noPath": [-32602, "invalid params: repositoryPath is required when plainFolder is true", {"code": "invalid-params"}], "blankPath": [-32602, "invalid params: repositoryPath is required when plainFolder is true", {"code": "invalid-params"}], "relative": [-32602, "invalid params: repositoryPath must be an absolute path when plainFolder is true", {"code": "invalid-params"}], "insideRepo": [-32602, "<scratch>/repo/sub is inside the git repository <scratch>/repo; choose a folder outside any git repository or create a git workspace", {"code": "plain-folder-path-rejected", "reason": "inside-git-repo", "path": "<scratch>/repo/sub", "repositoryRoot": "<scratch>/repo"}], "insideRoot": [-32602, "<root>/x is inside the Intent workspaces folder; choose a folder outside it", {"code": "plain-folder-path-rejected", "reason": "inside-workspaces-root", "path": "<root>/x"}], "containsRoot": [-32602, "<rootParent> contains the Intent workspaces folder; choose a folder that does not hold it", {"code": "plain-folder-path-rejected", "reason": "contains-workspaces-root", "path": "<rootParent>"}], "notADir": [-32602, "<scratch>/file.txt exists and is not a folder", {"code": "plain-folder-path-rejected", "reason": "not-a-directory", "path": "<scratch>/file.txt"}], "parentMissing": [-32602, "<scratch>/no/such does not exist and neither does its parent folder", {"code": "plain-folder-path-rejected", "reason": "parent-missing", "path": "<scratch>/no/such"}], "notBool": [-32602, "invalid params: invalid type: string \"yes\", expected a boolean", {"code": "invalid-params"}]}' "$pp"

# ---- workspace.create isNewRepo / derived names, workspace.initializeRepository ----
nscratch="$data/newrepo-scratch"; mkdir -p "$nscratch"
nr="$(python3 -I "$root/scripts/newrepoprobe.py" "$sock" "$nscratch" 2>&1 || true)"
check "isNewRepo initializes the folder (git init -b main, starter files, Initial commit) and works directly in it on the branch" '"fresh": [{"checkoutMode": "direct", "worktreePath": "<scratch>/fresh", "repositoryPath": "<scratch>/fresh", "repositoryName": "fresh", "repositoryOwner": null, "branch": "feature"}, true, "feature", "Initial commit|Intent|intent@local", [".git", ".gitignore", "README.md"], "# fresh\n\nA new project created with Intent.\n"]' "$nr"
check "isNewRepo keeps a user README.md (intentd bug #27 overwrites it); an existing repository gets no new commit; delete keeps the repository" '"keepsUserFiles": ["my readme\n", true, ["Initial commit", "", ".gitignore", "README.md"], "direct"], "existingRepo": ["1", "second", "direct"], "delete": [{"success": true}, true, [".git", ".gitignore", "README.md"]]' "$nr"
check "workspace.create derives owner and name from a GitHub origin, else the folder name, as intentd" '"derived": [{"checkoutMode": "worktree", "worktreePath": "<root>/<id>/widget", "repositoryPath": "<scratch>/local-name", "repositoryName": "Widget", "repositoryOwner": "Acme", "branch": "named"}, "widget", "Other", "Acme"], "basename": [null, "plain-name"]' "$nr"
check "workspace.initializeRepository is idempotent and refuses a relative path (intentd bug #28); create errors follow intentd" '"initializeRepository": [{"success": true}, "Initial commit", {"success": true}, "1", [-32602, "invalid params: path must be absolute: rel/x", {"code": "invalid-params"}], [-32602, "Missing required parameter: path", {"code": "invalid-params"}]], "errors": {"noPath": [-32602, "invalid params: repositoryPath is required when isNewRepo is true", {"code": "invalid-params"}], "githubUrl": [-32603, "workspace.create clone failed (clone-failed): git clone failed: Cloning into '\''repo'\''..."], "notBool": [-32602, "invalid params: invalid type: string \"yes\", expected a boolean", {"code": "invalid-params"}]}' "$nr"

# ---- workspace.create progressId / idempotencyKey ----
cpscratch="$data/create-scratch"; mkdir -p "$cpscratch"
cpr="$(python3 -I "$root/scripts/createprobe.py" "$sock" "$cpscratch" 2>&1 || true)"
check "workspace.create progressId: starting, base-refresh, worktree, finalizing, then complete and done after workspace:created" '"withRefresh": [["git:clone:progress", true, {"phase": "starting", "percent": 0, "message": "Preparing workspace...", "progressId": "pid-1"}], ["git:clone:progress", true, {"phase": "base-refresh", "percent": 20, "message": "Updating main from origin...", "progressId": "pid-1"}], ["git:clone:progress", true, {"phase": "worktree", "percent": 30, "message": "Creating linked worktree...", "progressId": "pid-1"}], ["git:clone:progress", true, {"phase": "finalizing", "percent": 95, "message": "Finalizing workspace...", "progressId": "pid-1"}], "workspace:created", ["git:clone:progress", true, {"phase": "complete", "percent": 100, "message": "Workspace ready", "progressId": "pid-1"}], ["git:clone:done", true, {"ok": true, "progressId": "pid-1"}]], "oneRequest": true' "$cpr"
check "progress without a base refresh, and for an isNewRepo direct checkout" '"noRefresh": [["git:clone:progress", true, {"phase": "starting", "percent": 0, "message": "Preparing workspace...", "progressId": "pid-2"}], ["git:clone:progress", true, {"phase": "worktree", "percent": 30, "message": "Creating linked worktree...", "progressId": "pid-2"}], ["git:clone:progress", true, {"phase": "finalizing", "percent": 95, "message": "Finalizing workspace...", "progressId": "pid-2"}], "workspace:created", ["git:clone:progress", true, {"phase": "complete", "percent": 100, "message": "Workspace ready", "progressId": "pid-2"}], ["git:clone:done", true, {"ok": true, "progressId": "pid-2"}]], "direct": [["git:clone:progress", true, {"phase": "starting", "percent": 0, "message": "Preparing workspace...", "progressId": "pid-3"}], ["git:clone:progress", true, {"phase": "checkout", "percent": 50, "message": "Checking out workspace branch...", "progressId": "pid-3"}], ["git:clone:progress", true, {"phase": "finalizing", "percent": 95, "message": "Finalizing workspace...", "progressId": "pid-3"}], "workspace:created", ["git:clone:progress", true, {"phase": "complete", "percent": 100, "message": "Workspace ready", "progressId": "pid-3"}], ["git:clone:done", true, {"ok": true, "progressId": "pid-3"}]]' "$cpr"
check "a failed create ends its progress with done ok:false; an early failure reports with no workspace; a shape error sends nothing" '"failed": ["invalid params: cannot resolve base ref '\''nope'\''", [["git:clone:progress", {"phase": "starting", "percent": 0, "message": "Preparing workspace...", "progressId": "pid-4"}], ["git:clone:progress", {"phase": "worktree", "percent": 30, "message": "Creating linked worktree...", "progressId": "pid-4"}], ["git:clone:done", {"ok": false, "error": "invalid params: cannot resolve base ref '\''nope'\''", "progressId": "pid-4"}]]], "failedEarly": ["invalid params: parent workspace ghost not found", [["git:clone:done", true, {"ok": false, "error": "invalid params: parent workspace ghost not found", "progressId": "pid-5"}]]], "shapeNoEvents": [-32602, []]' "$cpr"
check "workspace.create idempotencyKey replays the stored result (nothing runs, no progress); a failure is not stored" '"idempotent": [true, "k1", 1, []], "failureNotStored": ["invalid params: parent workspace ghost not found", "k4"]' "$cpr"

check "workspace.create githubUrl + clonePath clones (submodules, create progress scale) and provisions from the clone; skipIsolation clones under <root>/clones" '"githubClone": [{"repositoryPath": "<scratch>/cloned", "repositoryName": "cloned", "checkoutMode": "worktree"}, true, [["starting", 0], ["starting", 0]], ["Repository cloned"], [true]], "defaultTarget": ["<root>/clones/origin", true]' "$cpr"
check "githubUrl clone failures carry the category and detail; without clonePath the clone goes through the repository cache" '"cloneErrors": {"exists": [-32602, "workspace.create clone failed (destination-exists-non-empty): clone target already exists and is not empty: <scratch>/cloned", {"code": "destination-exists-non-empty", "detail": "clone target already exists and is not empty: <scratch>/cloned"}], "badUrl": [-32603, "workspace.create clone failed (clone-failed): git clone failed (exit status: 128): Cloning into '\''<scratch>/x'\''...\nfatal: '\''<scratch>/missing'\'' does not appear to be a git repository\nfatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights\nand the repository exists.", {"code": "clone-failed", "detail": "git clone failed (exit status: 128): Cloning into '\''<scratch>/x'\''...\nfatal: '\''<scratch>/missing'\'' does not appear to be a git repository\nfatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights\nand the repository exists."}], "cache": "direct"}' "$cpr"

# ---- repository cache (githubUrl) and repo.warmCache ----
cascratch="$data/cache-scratch"; mkdir -p "$cascratch"
cap="$(python3 -I "$root/scripts/cacheprobe.py" "$sock" "$cascratch" 2>&1 || true)"
check "workspace.create githubUrl clones into the repository cache and hydrates <root>/<id>/<slug> (direct on ext4): branch, origin, submodules from the cache" '"first": [{"checkoutMode": "direct", "repositoryName": "widget", "repositoryOwner": null}, "<root>/<id>/widget", "<root>/<id>/widget", true, "c1", true, "lib\n", true], "firstMilestones": [["starting", 0, "Preparing workspace..."], ["cache", 5, "Preparing repository cache..."], ["starting", 5, "Cloning repository..."], ["cache", 85, "Repository cache ready"], ["checkout", 88, "Checking out repository..."], ["finalizing", 95, "Finalizing workspace..."], ["complete", 100, "Workspace ready"]], "firstDone": [true]' "$cap"
check "a later create refreshes the cache (fetch, reset, submodules, clean) and sees the new commit; delete removes the owned checkout and keeps the cache" '"refreshed": ["v2\n", "direct", ["Preparing repository cache...", "Refreshing repository cache...", "Updating cache branch...", "Syncing submodules...", "Updating submodules...", "Updating submodules (1)", "Cleaning repository cache...", "Repository cache ready", "Updating submodules (1)"]], "delete": [{"success": true}, false, true]' "$cap"
check "a cache clone failure is a CloneFailed with no slot left behind; repo.warmCache starts a background refresh and checks its input" '"failed": [-32603, "workspace.create clone failed (clone-failed): git clone failed: Cloning into '\''repo'\''...", "clone-failed", false], "warm": [{"started": true, "owner": "acme", "repo": "widget"}, {"started": true, "owner": "acme", "repo": "widget"}], "warmErrors": [[-32602, "invalid params: githubUrl carries no owner/repo pair: nope", {"code": "invalid-params"}], [-32602, "invalid params: githubUrl carries an invalid owner segment: \"-x\"", {"code": "invalid-params"}], [-32602, "Missing required parameter: githubUrl", {"code": "invalid-params"}]]' "$cap"

# ---- terminal.* (PTY host on the FFM API) ----
tscratch="$data/term-scratch"; mkdir -p "$tscratch"
tp="$(python3 -I "$root/scripts/termprobe.py" "$sock" "$tscratch" 2>&1 || true)"
check "terminal.create runs the command on a PTY in the worktree; write echoes; getBuffer returns base64 with stream offsets" '"create": [["terminalId"], true], "write": {"ok": true}, "buffer": ["hello\r\nhello\r\n", "0", true, ["terminalId", "data", "daemonBootId", "startOffset", "endOffset"]]' "$tp"
check "terminal:data events carry every byte with contiguous offsets and the daemon boot id" '"dataEvents": [true, true, ["chunk", "daemonBootId", "endOffset", "startOffset", "terminalId"], true, true]' "$tp"
check "terminal.list and terminal.readOutput (header, ANSI-stripped lines, pages) follow intentd" '"list": [[{"id": "pty-N", "name": "Terminal", "cwd": "<wt>", "isExecutingCommand": true, "foregroundProcess": null, "lastProcess": null}], true, []], "readOutput": ["Terminal pty-N (cwd: <wt>)\n\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\nhello\r\nhello\r", {"items": ["hello\r"], "nextToken": "eyJiIjoxfQ"}]' "$tp"
check "resize and kill; a killed terminal exits with exitCode null; an exited command reports its code; env and TERM reach the child" '"resize": {"ok": true}, "kill": {"ok": true}, "killedExit": [{"terminalId": "pty-N", "exitCode": null, "signal": null}], "env": [true, true, true, [{"terminalId": "pty-N", "exitCode": 0, "signal": null}]], "empty": "Terminal has no output yet."' "$tp"
check "terminal errors follow intentd (not-found ids, base64, scope, portable-pty spawn texts; a missing cwd falls back to HOME)" '"errors": {"unknown": [-32602, "not found: pty-N", {"code": "not-found"}], "badId": [-32602, "not found: terminal bogus", {"code": "not-found"}], "badBase64": [-32602, "invalid params: invalid base64 data: Invalid symbol 33, offset 0.", {"code": "invalid-params"}], "readMissing": [-32603, "Internal error", "Terminal not found: pty-N"], "noWorkspace": [-32602, "workspaceId is required", {"code": "invalid-params"}], "badCommand": [-32603, "Internal error", "Unable to spawn no-such-command-xyz because:"], "badCwdFallsBack": true, "otherWorkspace": [-32603, "Internal error", "Terminal does not belong to this workspace"]}' "$tp"

# ---- script.* definitions ----
sscratch="$data/script-scratch"; mkdir -p "$sscratch"
sp="$(python3 -I "$root/scripts/scriptprobe.py" "$sock" "$sscratch" 2>&1 || true)"
check "script.list imports the repository config scripts once (saved, idle runtime)" '"bootstrap": {"scripts": [{"purpose": "saved", "id": "<dev>", "workspaceId": "<ws>", "name": "dev", "command": "npm run dev", "mode": "service", "category": "dev", "source": "user", "autoStart": false, "createdAt": "<t>", "runtime": {"status": "idle", "restartCount": 0}}, {"purpose": "saved", "id": "<test>", "workspaceId": "<ws>", "name": "test", "command": "npm test", "env": {"CI": "1"}, "mode": "command", "source": "user", "createdAt": "<t>", "runtime": {"status": "idle", "restartCount": 0}}]}, "bootstrapOnce": 2' "$sp"
check "script.create: purpose rules, sorted env, scripted ids, updates keep createdAt" '"create": {"purpose": "oneOff", "id": "<lint>", "workspaceId": "<ws>", "name": "lint", "command": "eslint .", "cwd": "web", "env": {"A": "1", "B": "2"}, "mode": "command", "source": "user", "createdAt": "<t>"}, "service": {"purpose": "saved", "id": "<api>", "workspaceId": "<ws>", "name": "api", "command": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\u00e9", "mode": "service", "source": "user", "autoStart": true, "createdAt": "<t>"}, "update": {"purpose": "oneOff", "id": "<lint>", "workspaceId": "<ws>", "name": "lint2", "command": "eslint src", "mode": "command", "source": "user", "createdAt": "<t>", "updatedAt": "<t>"}' "$sp"
check "script.list summary (newest first, 160-byte command preview, cursors) and full pages (oldest first)" '"summary": {"view": "summary", "scripts": [{"id": "<api>", "workspaceId": "<ws>", "name": "api", "mode": "service", "source": "user", "createdAt": "<t>", "autoStart": true, "purpose": "saved", "commandPreview": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "commandTruncated": true, "runtime": {"status": "idle", "restartCount": 0}}, {"id": "<lint>", "workspaceId": "<ws>", "name": "lint2", "mode": "command", "source": "user", "createdAt": "<t>", "updatedAt": "<t>", "purpose": "oneOff", "commandPreview": "eslint src", "commandTruncated": false, "runtime": {"status": "idle", "restartCount": 0}}], "nextCursor": "{\"version\":1,\"scope\":\"[\\\"script.list\\\",\\\"<ws>\\\",\\\"summary\\\",\\\"active\\\",null]\",\"created_at\":\"<t>\",\"id\":\"<lint>\"}"}, "summaryNext": ["dev", "test"], "fullPaged": [1, true, ["api", "dev", "lint2", "test"], ["lint2", "api"]]' "$sp"
check "script.get, archive (service and unknown skipped), restore, remove" '"get": {"purpose": "oneOff", "id": "<lint>", "workspaceId": "<ws>", "name": "lint2", "command": "eslint src", "mode": "command", "source": "user", "createdAt": "<t>", "updatedAt": "<t>", "runtime": {"status": "idle", "restartCount": 0}}, "archive": {"archived": ["<lint>"], "skipped": [{"scriptId": "<api>", "reason": "service"}, {"scriptId": "nope", "reason": "notFound"}]}, "afterArchive": [["api", "dev", "test"], [-32602, "invalid params: unknown script ID", {"code": "invalid-params"}]], "restore": {"restored": ["<lint>"], "skipped": []}, "remove": [{"ok": true, "scriptId": "<lint>"}, [-32602, "not found: script lint-1", {"code": "not-found"}]]' "$sp"
check "script definition errors follow intentd; a scriptId of another workspace is refused (intentd bug #30)" '"errors": {"noName": [-32602, "Missing required parameter: name", {"code": "invalid-params"}], "badMode": [-32602, "Invalid mode: daemon (expected \"service\" or \"command\")", {"code": "invalid-params"}], "badPurpose": [-32602, "Invalid purpose: unknown variant `forever`, expected `saved` or `oneOff`", {"code": "invalid-params"}], "oneOffService": [-32602, "invalid params: oneOff requires command mode and autoStart disabled", {"code": "invalid-params"}], "absoluteCwd": [-32602, "invalid params: cwd must be workspace-relative; absolute paths and '\''..'\'' components are unsupported. Use '\''.'\'' or omit cwd for the workspace root.", {"code": "invalid-params"}], "longName": [-32602, "invalid params: script.create: `name` is 5000 bytes; the limit is 4096 bytes (UTF-8)", {"code": "invalid-params"}], "remoteAuthor": [-32602, "remote-script-author-readonly: remoteAuthor is set by the backend", {"code": "invalid-params"}], "badView": [-32602, "invalid params: only active lists are supported; summary limit is 1\u2013200 and cursors must be nonempty", {"code": "invalid-params"}], "badLimit": [-32602, "invalid params: only active lists are supported; summary limit is 1\u2013200 and cursors must be nonempty", {"code": "invalid-params"}], "badCursor": [-32602, "invalid params: invalid or mismatched script list cursor", {"code": "invalid-params"}], "archivedList": [-32602, "invalid params: only active lists are supported; summary limit is 1\u2013200 and cursors must be nonempty", {"code": "invalid-params"}], "noIds": [-32602, "scriptIds must contain 1\u20131000 nonempty IDs", {"code": "invalid-params"}], "missingIds": [-32602, "scriptIds is required", {"code": "invalid-params"}], "getUnknown": [-32602, "invalid params: unknown script ID", {"code": "invalid-params"}], "badOffset": [-32602, "commandOffset must be a positive integer", {"code": "invalid-params"}], "otherWorkspace": [-32602, "not found: script api-1", {"code": "not-found"}]}' "$sp"

# ---- script runs (§5.8) ----
rscratch="$data/run-scratch"; mkdir -p "$rscratch"
rp="$(python3 -I "$root/scripts/runprobe.py" "$sock" "$rscratch" 2>&1 || true)"
check 'script.run returns exit code and PTY output; maxLines keeps the last lines; status records the user as starter' '"run": {"exitCode": 0, "output": "hi\r\nthere\r\n", "timedOut": false}, "runMaxLines": {"exitCode": 0, "output": "there\r\n", "timedOut": false}, "status": {"runId": "<id>", "status": "exited", "pid": "<pid>", "exitCode": 0, "startedAt": "<t>", "stoppedAt": "<t>", "restartCount": 0, "startedBy": {"kind": "user"}}' "$rp"
check 'script.output: line header, nextToken pages, cursor reads with stream positions; maxLines 1 is not '\''No output yet.'\'' (intentd bug #32)' '"output": "[3 lines]\nhi\r\nthere\r\n", "outputMax": "[showing last 1 of 3 lines]\n", "outputPage": {"items": ["there\r"], "nextToken": "eyJiIjoxfQ"}, "outputPageNext": {"items": ["hi\r"], "nextToken": null}, "cursorAndPage": [-32602, "cursor cannot be combined with paginate or nextToken", {"code": "invalid-params"}], "outputCursor": ["hi\r\nthere\r\n", "0", "11", "0", 3, ["daemonBootId", "data", "endOffset", "logStartOffset", "runId", "startOffset", "totalLines"]]' "$rp"
check 'a settled command run is its lastRun; scripts get FORCE_COLOR/PAGER/TERM, the repo'\''s commit identity and their env' '"lastRun": {"runId": "<id>", "outcome": "succeeded", "exitCode": 0, "startedAt": "<t>", "stoppedAt": "<t>", "startedBy": {"kind": "user"}}, "env": "bar 1 cat cat xterm-256color Probe probe@x\r\n"' "$rp"
check 'a failing oneOff command reports its code and is archived once settled' '"failed": {"exitCode": 3, "output": "bad\r\n", "timedOut": false}, "oneOffArchived": [[-32602, "invalid params: unknown script ID", {"code": "invalid-params"}], ["echo", "env"]]' "$rp"
check 'script.run timeout kills the run: cancelled with '\''command timed out'\''' '"timeout": {"exitCode": -1, "output": "start\r\n", "timedOut": true}, "timeoutFast": true, "timeoutStatus": {"runId": "<id>", "status": "exited", "pid": "<pid>", "exitCode": -1, "startedAt": "<t>", "stoppedAt": "<t>", "restartCount": 0, "error": "exit status unobservable", "startedBy": {"kind": "user"}}, "timeoutLastRun": {"runId": "<id>", "outcome": "cancelled", "startedAt": "<t>", "stoppedAt": "<t>", "error": "command timed out", "startedBy": {"kind": "user"}}' "$rp"
check 'script.start runs a service, detects its local URL, and is idempotent; script.run refuses a running script' '"start": [["ok", "runId", "scriptId"], true, "web-id"], "running": {"runId": "<id>", "status": "running", "pid": "<pid>", "startedAt": "<t>", "restartCount": 0, "detectedUrl": "http://localhost:5173/app", "startedBy": {"kind": "user"}}, "startAgain": true, "runService": {"output": "", "warning": "Script is already running; wait for it to finish or use script.stop."}' "$rp"
check 'script.stop ends the service without an unobservable-exit error (intentd bug #31); events stream state and positioned output' '"stop": {"ok": true, "scriptId": "web-id"}, "stopped": {"runId": "<id>", "status": "exited", "pid": "<pid>", "exitCode": -1, "startedAt": "<t>", "stoppedAt": "<t>", "restartCount": 0, "detectedUrl": "http://localhost:5173/app", "startedBy": {"kind": "user"}}, "stopAgain": {"ok": true, "scriptId": "web-id"}, "serviceEvents": [["starting", "running", "running", "exited", "idle"], "serving at http://localhost:5173/app\r\n", ["chunk", "daemonBootId", "endOffset", "runId", "scriptId", "startOffset"], "0"], "serviceOutput": "[2 lines]\nserving at http://localhost:5173/app\r\n"' "$rp"
check 'a service that exits under 2 s is not restarted; restart gets a new run; remove stops a running script' '"tooFast": [["starting", "running", "exited"], "\r\n--- Exited too quickly (Nms) \u2014 not restarting. Check your configuration. ---\r\n", {"runId": "<id>", "status": "exited", "pid": "<pid>", "exitCode": 0, "startedAt": "<t>", "stoppedAt": "<t>", "restartCount": 0, "startedBy": {"kind": "user"}}], "restart": [["ok", "runId", "scriptId"], true, ["exited", "restarting", "running"]], "removeRunning": {"ok": true, "scriptId": "long-id"}, "afterRemove": [-32602, "not found: script long-id", {"code": "not-found"}]' "$rp"
check 'Workspace.scriptsRunning is true while a command runs; workspace:scriptsRunning-changed reports each flip' '"scriptsRunning": [true, null, [{"workspaceId": "<ws>", "scriptsRunning": true}, {"workspaceId": "<ws>", "scriptsRunning": false}]]' "$rp"
check 'script run errors follow intentd; no run yet is '\''No output yet.'\''' '"errors": {"startUnknown": [-32602, "not found: script nope", {"code": "not-found"}], "stopUnknown": [-32602, "not found: script nope", {"code": "not-found"}], "statusUnknown": [-32602, "not found: script nope", {"code": "not-found"}], "outputUnknown": [-32602, "not found: script nope", {"code": "not-found"}], "runNoWorkspace": [-32602, "workspaceId is required", {"code": "invalid-params"}], "noOutputYet": "No output yet.", "noOutputYetPage": {"items": [], "nextToken": null}, "noOutputYetCursor": {"runId": null, "daemonBootId": "<id>", "data": "", "startOffset": "0", "endOffset": "0", "logStartOffset": "0", "totalLines": 0}}' "$rp"

# ---- workspace setup stage (§5.25, §6.5) ----
uscratch="$data/setup-scratch"; mkdir -p "$uscratch"
up="$(python3 -I "$root/scripts/setupprobe.py" "$sock" "$uscratch" 2>&1 || true)"
check 'workspace.create runs its setupScript in the Setup Script terminal (env vars, private file removed, timing summary)' '"explicit": [[["workspace:setup:started", {}], ["workspace:setup:completed", {"ranScript": true, "exitCode": 0}]], "main=s1 branch=setup-ok wt=s1 src=\n1\n\nSetup script completed in Ns (exit code 0)\n", [0]], "setupFileRemoved": []' "$up"
check 'a failing repo-config setupScript reports its exit code and starts no autoStart script' '"failing": [[["workspace:setup:started", {}], ["workspace:setup:completed", {"ranScript": true, "exitCode": 3}]], "failing\n\nSetup script failed in Ns (exit code 3)\n", [3], ["idle"]]' "$up"
check 'without a setup script the stage completes at once and autoStart services start; skipWorktree runs no setup' '"none": [[["workspace:setup:completed", {"ranScript": false}]], [["manual", "idle"], ["svc", "running"]]], "skip": [["workspace:setup:completed", {"ranScript": false}]]' "$up"
check 'workspace.getSetupScript / saveSetupScript keep the script in the repo config' '"getEmpty": {"setupScript": {"script": "", "updatedAt": 0}}, "save": {"setupScript": {"script": "npm ci", "updatedAt": "<ms>", "generatedBy": "user"}}, "get": {"setupScript": {"script": "npm ci", "updatedAt": "<ms>", "generatedBy": "user"}}, "config": {"config": {"setupScript": "npm ci"}}, "clear": [{"setupScript": {"script": "", "updatedAt": "<ms>", "generatedBy": "user"}}, {"config": {}}]' "$up"
check 'workspace.detectProjectType (later manifests win) and generateSetupScript templates' '"detectNone": {"projectType": null}, "detect": {"projectType": "rust"}, "generate": {"setupScript": {"script": "#!/usr/bin/env bash\nset -euo pipefail\n# Available variables: $MAIN_CHECKOUT, $WORKTREE_PATH, $BRANCH_NAME, $SOURCE_BRANCH\n\n# Copy environment files from the main checkout\nfor envfile in .env .env.local .env.development .env.development.local; do\n  if [ -f \"$MAIN_CHECKOUT/$envfile\" ]; then\n    cp \"$MAIN_CHECKOUT/$envfile\" \"./$envfile\"\n    echo \"Copied $envfile\"\n  fi\ndone\n\necho \"Fetching Cargo dependencies...\"\ncargo fetch\n", "projectType": "rust", "updatedAt": "<ms>", "generatedBy": "agent"}}' "$up"
check 'setup-script errors follow intentd' '"errors": {"getUnknown": [-32602, "Workspace not found", {"code": "not-found"}], "noWorkspace": [-32602, "Missing required parameter: workspaceId", {"code": "invalid-params"}], "noScript": [-32602, "Missing required parameter: script", {"code": "invalid-params"}], "badSetupType": [-32602, "invalid params: invalid type: integer `5`, expected a string", {"code": "invalid-params"}]}' "$up"

# ---- archive scripts (intent-hq/intent#8850) ----
ascratch="$data/archive-scratch"; mkdir -p "$ascratch"
ap="$(python3 -I "$root/scripts/archiveprobe.py" "$sock" "$ascratch" 2>&1 || true)"
check 'the repo archiveScript runs once per Active to Archived flip and on delete of an active workspace; a failure shows on the card' '"archive": ["arch-a arepo arepo arepo"], "archiveAgain": 1, "afterUnarchive": 2, "noLeftovers": [], "delete": "arch-del arepo arepo arepo", "failure": "Archive script failed (exit code 4)."' "$ap"

# ---- standalone retire / revive (§5.1) ----
sscr="$data/standalone-scratch"; mkdir -p "$sscr"
sp2="$(python3 -I "$root/scripts/standaloneprobe.py" "$sock" "$sscr" 2>&1 || true)"
check 'a direct checkout is not retired while its folder holds uncommitted changes, unpushed commits or a stash' '"mode": ["direct", true, null], "uncommitted": [-32602, "invalid input: workspace <ws> cannot be retired: its folder is its own repository and still holds work no remote has (uncommitted changes); push or discard it first", {"code": "invalid-params"}], "unpushed": [-32602, "invalid input: workspace <ws> cannot be retired: its folder is its own repository and still holds work no remote has (unpushed commits); push or discard it first", {"code": "invalid-params"}], "stash": [-32602, "invalid input: workspace <ws> cannot be retired: its folder is its own repository and still holds work no remote has (a stash); push or discard it first", {"code": "invalid-params"}]' "$sp2"
check 'retire removes a clean standalone folder; revive clones the repo cache on <branch>-2 from the default branch' '"retired": ["Retired", false, false], "revived": ["Active", "s1-2", "direct", true, true, "s1-2", false]' "$sp2"
check 'an evicted cache is cloned again from the recorded origin; without one the revive is refused' '"recloned": ["Active", "s1-2-2", true], "noCache": [[-32602, "invalid input: workspace <ws> cannot be revived: its folder was its own repository and no repository cache holds that repository; create a new workspace instead", {"code": "invalid-params"}], "Retired"]' "$sp2"

# ---- providers.* (§5.54) ----
pp="$(python3 -I "$root/scripts/providerprobe.py" "$sock" 2>&1 || true)"
check 'providers.catalog rows equal intentd'\''s provider_row over the generated registry; no profiles yet' '"catalog": {"providers": [{"id": "auggie", "supportsFastMode": false, "legacyAliases": ["default", "acp", "augment"], "displayName": "Augment Auggie", "shortName": "Auggie", "command": "auggie", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "auggie login", "npxLoginCommandHint": "npx --ignore-scripts=false --include=optional --allow-scripts=@augmentcode/auggie@1.2.2 -y @augmentcode/auggie@1.2.2 login", "loginDocsUrl": "https://docs.augmentcode.com/cli/overview", "authErrorPatterns": ["authentication required", "auggie login", "please run `auggie login`"], "visible": true}, {"id": "claude-code", "supportsFastMode": true, "displayName": "Anthropic Claude Code", "shortName": "Claude Code", "command": "claude-agent-acp", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "claude auth login", "npxLoginCommandHint": "npx --ignore-scripts=false --include=optional --allow-scripts=@anthropic-ai/claude-code@2.1.309 -y @anthropic-ai/claude-code@2.1.309 auth login", "loginDocsUrl": "https://code.claude.com/docs/en/quickstart#step-2-log-in-to-your-account", "visible": true}, {"id": "codex", "supportsFastMode": true, "displayName": "OpenAI Codex", "shortName": "Codex", "command": "codex-acp", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "codex login --device-auth", "npxLoginCommandHint": "npx --ignore-scripts=false --include=optional --allow-scripts=@openai/codex@0.172.0 -y @openai/codex@0.172.0 login --device-auth", "loginDocsUrl": "https://developers.openai.com/codex/cli#cli-setup", "visible": true}, {"id": "cortex", "supportsFastMode": false, "displayName": "Snowflake Cortex", "shortName": "Cortex", "command": "cortex-acp", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": false, "requiresEnvVar": "INTENTD_ENABLE_CORTEX", "visible": false}, {"id": "opencode", "supportsFastMode": false, "displayName": "OpenCode", "shortName": "OpenCode", "command": "opencode", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": false, "loginCommandHint": "opencode auth login", "npxLoginCommandHint": "npx --ignore-scripts=false --include=optional --allow-scripts=opencode-ai@1.19.6 -y opencode-ai@1.19.6 auth login", "loginDocsUrl": "https://opencode.ai/docs#configure", "visible": true}, {"id": "unsloth", "supportsFastMode": false, "displayName": "Unsloth", "shortName": "Unsloth", "command": "opencode", "canBeDisabled": true, "supportsTestPrompt": false, "supportsProfiles": false, "visible": true}, {"id": "pi", "supportsFastMode": false, "displayName": "Pi", "shortName": "Pi", "command": "pi-acp", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": false, "loginDocsUrl": "https://pi.dev/docs/latest/quickstart", "visible": true}, {"id": "droid", "supportsFastMode": false, "displayName": "Factory Droid", "shortName": "Droid", "command": "droid", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginDocsUrl": "https://docs.factory.ai/cli/getting-started/overview", "requiresEnvVar": "INTENTD_ENABLE_DROID", "visible": false}, {"id": "grok", "supportsFastMode": false, "displayName": "Grok Build", "shortName": "Grok", "command": "grok", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "grok login", "npxLoginCommandHint": "npx --ignore-scripts=false --include=optional --allow-scripts=@xai-official/grok@1.0.89 -y @xai-official/grok@1.0.89 login", "loginDocsUrl": "https://docs.x.ai/build/enterprise#authentication", "visible": true}, {"id": "antigravity", "supportsFastMode": false, "displayName": "Google Antigravity", "shortName": "Antigravity", "command": "agy", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": false, "loginCommandHint": "agy acp --login", "loginDocsUrl": "https://antigravity.google/docs", "authErrorPatterns": ["authentication required"], "visible": true}, {"id": "cursor", "supportsFastMode": false, "displayName": "Cursor", "shortName": "Cursor", "command": "cursor-agent", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "cursor-agent login", "loginDocsUrl": "https://cursor.com/docs/cli/reference/authentication", "authErrorPatterns": ["authentication required"], "visible": true}, {"id": "dsh", "supportsFastMode": false, "displayName": "DeepSeek Harness", "shortName": "DSH", "command": "dsh", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": true, "loginCommandHint": "dsh web", "loginDocsUrl": "https://github.com/deepseek-ai/deepseek-harness/blob/main/docs/user/guide/providers.md", "authErrorPatterns": ["no api key for provider route"], "visible": true}, {"id": "mock", "supportsFastMode": false, "displayName": "Mock (E2E)", "shortName": "Mock", "command": "node", "canBeDisabled": true, "supportsTestPrompt": true, "supportsProfiles": false, "requiresEnvVar": "MOCK_AGENT_SCRIPT_PATH", "visible": false}], "profiles": [], "defaultRemoteLaunch": {"auggie": "machine-sign-in", "claude-code": "machine-sign-in", "codex": "machine-sign-in", "droid": "machine-sign-in", "grok": "machine-sign-in", "cursor": "machine-sign-in", "dsh": "machine-sign-in"}}, "listEmpty": {"profiles": [], "defaults": [{"baseProviderId": "auggie", "providerRef": "auggie", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "claude-code", "providerRef": "claude-code", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "codex", "providerRef": "codex", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "droid", "providerRef": "droid", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "grok", "providerRef": "grok", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "cursor", "providerRef": "cursor", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}, {"baseProviderId": "dsh", "providerRef": "dsh", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}], "revision": 0}' "$pp"
check 'profiles.create masks secrets, keeps empty values and account folders visible, marks folders not remote-compatible' '"create": [{"profile": {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work", "backup": false, "env": [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********"}, {"key": "EMPTY", "kind": "set", "value": ""}, {"key": "DROP", "kind": "unset"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": true}, "revision": 1}, true], "folder": {"profile": {"id": "<b>", "providerRef": "claude-code@<b>", "baseProviderId": "claude-code", "name": "Personal", "backup": true, "env": [{"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-personal"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": false, "remoteIncompatibility": {"reason": "account-folder", "keys": ["CLAUDE_CONFIG_DIR"]}}, "revision": 2}' "$pp"
check 'profiles.update keeps saved values, a no-op update keeps the revision; reorder and updateDefault (credential auto-mark)' '"update": {"profile": {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false, "env": [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********"}, {"key": "X_NEW", "kind": "set", "value": "********"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": true}, "revision": 3, "activation": {"envChanged": true, "runningProcesses": 0}}, "updateNoop": {"profile": {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false, "env": [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********"}, {"key": "X_NEW", "kind": "set", "value": "********"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": true}, "revision": 3, "activation": {"envChanged": false, "runningProcesses": 0}}, "reorder": {"profiles": [{"id": "<b>", "providerRef": "claude-code@<b>", "baseProviderId": "claude-code", "name": "Personal", "backup": true, "env": [{"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-personal"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": false, "remoteIncompatibility": {"reason": "account-folder", "keys": ["CLAUDE_CONFIG_DIR"]}}, {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false, "env": [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********"}, {"key": "X_NEW", "kind": "set", "value": "********"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": true}], "revision": 4}, "default": {"defaultConfig": {"baseProviderId": "codex", "providerRef": "codex", "name": "Team", "env": [{"key": "OPENAI_API_KEY", "kind": "set", "value": "********"}], "settingsFingerprint": "<fp>", "activation": {"runningProcesses": 0}, "remoteLaunch": "send", "remoteCompatible": true}, "revision": 5, "activation": {"envChanged": true, "runningProcesses": 0}}' "$pp"
check 'profiles.list and the catalog'\''s profile summaries, remote launch and Default names' '"list": {"profiles": [{"id": "<b>", "providerRef": "claude-code@<b>", "baseProviderId": "claude-code", "name": "Personal", "backup": true, "env": [{"key": "CLAUDE_CONFIG_DIR", "kind": "set", "value": "~/.claude-personal"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": false, "remoteIncompatibility": {"reason": "account-folder", "keys": ["CLAUDE_CONFIG_DIR"]}}, {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false, "env": [{"key": "ANTHROPIC_API_KEY", "kind": "set", "value": "********"}, {"key": "X_NEW", "kind": "set", "value": "********"}], "settingsFingerprint": "<fp>", "createdAt": "<t>", "updatedAt": "<t>", "activation": {"runningProcesses": 0}, "remoteCompatible": true}], "defaults": [{"baseProviderId": "claude-code", "providerRef": "claude-code", "name": "Default", "env": [], "settingsFingerprint": "", "activation": {"runningProcesses": 0}, "remoteLaunch": "machine-sign-in", "remoteCompatible": false, "remoteIncompatibility": {"reason": "not-marked", "keys": []}}], "revision": 5}, "catalogProfiles": {"profiles": [{"id": "<b>", "providerRef": "claude-code@<b>", "baseProviderId": "claude-code", "name": "Personal", "backup": true, "remoteCompatible": false, "remoteIncompatibility": {"reason": "account-folder", "keys": ["CLAUDE_CONFIG_DIR"]}}, {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false, "remoteCompatible": true}], "defaultRemoteLaunch": {"auggie": "machine-sign-in", "claude-code": "machine-sign-in", "codex": "send", "droid": "machine-sign-in", "grok": "machine-sign-in", "cursor": "machine-sign-in", "dsh": "machine-sign-in"}, "defaultNames": {"codex": "Team"}}' "$pp"
check 'profile validation errors follow intentd (field errors, reserved keys, folders on remote machines)' '"errors": {"fields": [-32602, "invalid params: provider profile validation failed", {"code": "invalid-params", "fieldErrors": [{"field": "name", "code": "name-reserved", "message": "Default names the original configuration; choose another name."}, {"field": "env[0].key", "code": "env-key-reserved", "message": "PATH is reserved: Intent rewrites PATH at launch with the enhanced executable path"}, {"field": "env[1].key", "code": "env-key-invalid", "message": "Use letters, digits and underscores, starting with a letter or underscore (at most 128)."}, {"field": "env[2].value", "code": "env-value-placeholder", "message": "The masked placeholder cannot be saved; keep the saved value instead."}, {"field": "env[3].kind", "code": "env-keep-missing", "message": "keep is only valid when updating a saved entry."}]}], "duplicate": [-32602, "invalid params: provider profile validation failed", {"code": "invalid-params", "fieldErrors": [{"field": "name", "code": "name-duplicate", "message": "Another profile for this provider already uses this name."}]}], "unsupported": [-32602, "invalid params: provider profile validation failed", {"code": "invalid-params", "fieldErrors": [{"field": "baseProviderId", "code": "base-provider-unsupported", "message": "opencode does not support profiles."}]}], "noBase": [-32602, "invalid params: missing required param: baseProviderId", {"code": "invalid-params"}], "badEnv": [-32602, "invalid params: env[0].kind must be \"set\", \"unset\" or \"keep\"", {"code": "invalid-params"}], "unknown": [-32602, "not found: provider profile pnope", {"code": "not-found"}], "noId": [-32602, "Missing required parameter: profileId", {"code": "invalid-params"}], "reorderIncomplete": [-32602, "invalid params: provider profile validation failed", {"code": "invalid-params", "fieldErrors": [{"field": "profileIds[1]", "code": "profile-order-duplicate", "message": "<a> appears more than once."}, {"field": "profileIds[2]", "code": "profile-order-unknown", "message": "zz is not a saved claude-code profile."}, {"field": "profileIds", "code": "profile-order-incomplete", "message": "List every saved claude-code profile exactly once (1 missing)."}]}], "remoteFolder": [-32602, "invalid params: provider profile validation failed", {"code": "invalid-params", "fieldErrors": [{"field": "remoteCompatible", "code": "remote-account-folder", "message": "CLAUDE_CONFIG_DIR is an account folder on this backend, so this configuration can'\''t be used on remote machines. Turn off Use on remote machines, or remove the folder."}]}]}' "$pp"
check 'profiles.delete and providers:profiles-changed events' '"delete": [{"profileId": "<b>", "revision": 6}, 1], "events": [{"revision": 1, "change": "created", "profileId": "<a>", "profile": {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work", "backup": false}}, {"revision": 2, "change": "created", "profileId": "<b>", "profile": {"id": "<b>", "providerRef": "claude-code@<b>", "baseProviderId": "claude-code", "name": "Personal", "backup": true}}, {"revision": 3, "change": "updated", "profileId": "<a>", "profile": {"id": "<a>", "providerRef": "claude-code@<a>", "baseProviderId": "claude-code", "name": "Work 2", "backup": false}, "envChanged": true}, {"revision": 4, "change": "reordered", "baseProviderId": "claude-code"}, {"revision": 5, "change": "default-updated", "baseProviderId": "codex", "envChanged": true}, {"revision": 6, "change": "deleted", "profileId": "<b>"}]' "$pp"

# ---- specialist.* (§5.11) ----
spscr="$data/spec-scratch"; mkdir -p "$spscr"
sp3="$(python3 -I "$root/scripts/specprobe.py" "$sock" "$spscr" 2>&1 || true)"
check 'specialist.list: the embedded v3.19 bundle (Ralph retired) plus a Claude agent import, paged' '"list": [["chief-of-staff", "developer", "helper", "maintenance-coordinator", "pr-reviewer", "product-manager", "ui-designer", "vulnerability-scanner"], null, ["behaviorPrompt", "description", "icon", "id", "isCustomized", "name", "prompt", "roleReminder", "source"], ["bundled", "bundled", "user", "bundled", "bundled", "bundled", "bundled", "bundled"]], "paged": [["chief-of-staff", "developer", "helper"], true], "imported": {"specialist": {"id": "helper", "name": "helper", "description": "Helps", "codingAgent": "claude-code", "prompt": "Do help.", "behaviorPrompt": "Do help.", "source": "user", "path": "<claude>/helper.md", "isCustomized": false, "importedFrom": "claude-code", "model": "sonnet", "unsupportedFields": ["tools"]}}' "$sp3"
check 'specialist.create renders intentd'\''s frontmatter; a user override carries its bundled baseline' '"create": {"specialist": {"id": "developer", "name": "My \"Dev\"", "description": "line\nbreak", "model": "gpt-5", "icon": "verifier", "modelOptions": [{"provider": "codex", "model": "gpt-5", "hint": "h"}], "prompt": "Do it.", "behaviorPrompt": "Do it.", "source": "user", "isCustomized": true, "path": "<user>/developer.md"}}, "file": "---\nname: \"My \\\"Dev\\\"\"\ndescription: \"line\\nbreak\"\nmodel: \"gpt-5\"\nmodelOptions: [{\"provider\":\"codex\",\"model\":\"gpt-5\",\"hint\":\"h\"}]\n---\n\nDo it.", "override": ["user", true, ["behaviorPrompt", "description", "name", "roleReminder"], "verifier"]' "$sp3"
check 'specialist.edit and delete' '"edit": {"specialist": {"id": "developer", "name": "D2", "description": "", "icon": "verifier", "teamAgents": ["pr-reviewer"], "hidden": true, "prompt": "", "behaviorPrompt": "", "source": "user", "isCustomized": true, "path": "<user>/developer.md"}}, "delete": [{"success": true}, false]' "$sp3"
check 'specialist errors follow intentd' '"errors": {"badId": [-32602, "invalid specialist id: \"a/b\"", {"code": "invalid-params"}], "unknown": [-32602, "specialist not found: nope", {"code": "not-found"}], "bundledScope": [-32602, "bundled specialists are read-only", {"code": "invalid-params"}], "badScope": [-32602, "invalid scope: \"team\"", {"code": "invalid-params"}], "exists": [-32602, "specialist already exists in user scope: dup", {"code": "invalid-params"}], "compound": [-32602, "model must be a bare model id without '\'':'\'' (got \"codex:gpt-5\"); pass the provider separately alongside the bare model", {"code": "invalid-params"}], "badRole": [-32602, "role must be \"orchestrator\", \"internal\", or \"\"", {"code": "invalid-params"}], "importedEdit": [-32602, "Imported Claude agent helper is read-only. Edit its original Claude file or create an Intent specialist override.", {"code": "invalid-params"}], "noSpec": [-32602, "Missing required parameter: spec", {"code": "invalid-params"}], "badProvider": [-32602, "unknown provider: nope", {"code": "invalid-params"}], "missingEdit": [-32602, "specialist not found in user scope: nope", {"code": "not-found"}]}' "$sp3"

# ---- skill.list and plugin.* (§5.11) ----
skscr="$data/skill-scratch"; mkdir -p "$skscr"
sk="$(python3 -I "$root/scripts/skillprobe.py" "$sock" "$skscr" 2>&1 || true)"
check 'skill.list: user tiers (CLAUDE_CONFIG_DIR, depth 3), the project tier wins a name, a skill without a description is skipped' '{"name": "claude-one", "description": "from CLAUDE_CONFIG_DIR", "location": "<claude>/skills/claude-one/SKILL.md", "scope": "user"}, {"name": "deep", "description": "3 levels down", "location": "<home>/.agents/skills/nested/a/b/deep/SKILL.md", "scope": "user", "compatibility": "1.5e300"}, {"name": "dup", "description": "project wins", "location": "<wt>/.agents/skills/dup/SKILL.md", "scope": "project"}' "$sk"
check 'skill.list: a project skill with allowed-tools' '{"name": "proj", "description": "Project skill: uses a colon", "location": "<wt>/.claude/skills/proj/SKILL.md", "scope": "project", "allowedTools": "Read, Grep"}' "$sk"
check 'skills:changed on the first listing and on a change, not on a repeat' '"eventFirst": [{"workspaceId": "<ws>"}], "eventSame": 0, "added": [["added", "project"], ["claude-one", "user"], ["deep", "user"], ["dup", "project"], ["intent-app", "user"], ["proj", "project"]], "eventAdded": 1' "$sk"
check 'skill.list pages with limit / nextToken' '"paged": [[["added", "project"], ["claude-one", "user"]], {"version": 1, "scope": "<scope>", "offset": 2}, [["deep", "user"], ["dup", "project"]]]' "$sk"
check 'the bundled intent-app kit is written with its version marker' '"kit": [".intent-bundled-version", "SKILL.md", "intent-sdk", "schema", "templates"], "kitVersion": "intent-hq/intent-apps@5e4ca6f855b8c122d8e116860f180d951c26e9b1"' "$sk"
check 'plugin.install copies a folder (no .git), reports diagnostics and MCP servers; a second install fails' '"install": {"plugin": {"name": "kit", "version": "1.0", "author": {"name": "A"}, "enabled": true, "status": "ok", "path": "<home>/.intent/plugins/kit", "source": "<scratch>/plug", "sourceKind": "path", "skills": ["dup", "helper"], "mcpServers": [{"id": "plugin:kit/local", "name": "local", "sessionName": "kit-local", "transport": "stdio"}, {"id": "plugin:kit/remote", "name": "remote", "sessionName": "kit-remote", "transport": "streamable-http"}], "diagnostics": ["plugin.json: unknown field `extra` ignored", "mcp.json: server `plain`: `url` must use https for non-loopback hosts; skipped"]}}, "installAgain": [-32602, "plugin `kit` is already installed; update or uninstall it first", {"code": "invalid-params"}]' "$sk"
check 'plugin skills join skill.list as <plugin>:<skill>; toggle hides them; update re-copies' '"withPlugin": [["added", "project"], ["claude-one", "user"], ["deep", "user"], ["dup", "project"], ["intent-app", "user"], ["kit:dup", "user"], ["kit:helper", "user"], ["proj", "project"]], "toggleOff": false, "withoutPlugin": [["added", "project"], ["claude-one", "user"], ["deep", "user"], ["dup", "project"], ["intent-app", "user"], ["proj", "project"]], "update": ["dup", "helper", "second"]' "$sk"
check 'plugin.list, the plugins.json registry and plugin.uninstall keepData' '"plugins": {"plugins": [{"name": "kit", "version": "1.0", "author": {"name": "A"}, "enabled": true, "status": "ok", "path": "<home>/.intent/plugins/kit", "source": "<scratch>/plug", "sourceKind": "path", "skills": ["dup", "helper", "second"], "mcpServers": [{"id": "plugin:kit/local", "name": "local", "sessionName": "kit-local", "transport": "stdio"}, {"id": "plugin:kit/remote", "name": "remote", "sessionName": "kit-remote", "transport": "streamable-http"}], "diagnostics": ["plugin.json: unknown field `extra` ignored", "mcp.json: server `plain`: `url` must use https for non-loopback hosts; skipped"]}]}, "registry": {"kit": ["enabled", "installedAt", "kind", "source"]}, "uninstall": [{"name": "kit", "removed": true}, true]' "$sk"
check 'skill.list and plugin.* errors follow intentd' '"errors": {"noWs": [-32602, "Missing required parameter: workspaceId", {"code": "invalid-params"}], "unknownWs": [-32602, "Workspace not found", {"code": "not-found"}], "agent": [-32602, "agent a1 is not in this workspace", {"code": "invalid-params"}], "badToken": [-32602, "invalid or mismatched nextToken for skill.list:<ws>", {"code": "invalid-params"}], "noSource": [-32602, "Missing required parameter: source", {"code": "invalid-params"}], "relative": [-32602, "source must be a git URL or an absolute folder path", {"code": "invalid-params"}], "missingFolder": [-32602, "folder `/nonexistent/x` does not exist", {"code": "invalid-params"}], "badGit": [-32602, "invalid git URL", {"code": "invalid-params"}], "notPlugin": [-32602, "not a valid plugin: plugin.json is missing", {"code": "invalid-params"}], "toggleMissing": [-32602, "plugin `kit` is not installed", {"code": "not-found"}], "toggleNoFlag": [-32602, "enabled is required", {"code": "invalid-params"}], "updateMissing": [-32602, "plugin `nope` is not installed", {"code": "not-found"}], "uninstallDot": [-32602, "plugin `../x` is not installed", {"code": "not-found"}]}' "$sk"

# ---- mcp.servers.*, mcp.oauth.*, mcp.testConnection (§5.22) ----
mcpscr="$data/mcp-scratch"; mkdir -p "$mcpscr"
mcpo="$(python3 -I "$root/scripts/mcpprobe.py" "$sock" "$mcpscr" 2>&1 || true)"
check 'mcp.servers.create stores a redacted config; a duplicate id fails; a new server is stopped' '"empty": {"servers": []}, "create": {"server": {"id": "fake", "transport": "stdio", "command": "/usr/bin/python3", "args": ["-I", "<probe>", "--stdio-server"], "env": {"SECRET_ENV": "********", "N": "********"}, "name": "fake", "enabled": false}}, "createDup": [-32602, "mcp server already exists: fake", {"code": "invalid-params"}], "statusStopped": {"status": {"serverId": "fake", "state": "stopped"}}' "$mcpo"
check 'toggle on spawns the stdio server (MCP handshake, tool count) and publishes mcp.servers:status-changed' '"toggleOn": {"status": {"serverId": "fake", "state": "running", "pid": "<n>", "toolCount": 2, "startedAt": "<n>"}}, "eventsOn": [["mcp.servers:status-changed", {"serverId": "fake", "status": {"serverId": "fake", "state": "running", "pid": "<n>", "toolCount": 2, "startedAt": "<n>"}}]]' "$mcpo"
check 'update keeps a redacted value, drops an unknown placeholder and restarts (stopped, then running)' '"update": {"server": {"id": "fake", "transport": "stdio", "command": "/usr/bin/python3", "args": ["-I", "<probe>", "--stdio-server"], "env": {"SECRET_ENV": "********", "NEW": "********"}, "name": "Fake", "enabled": true}}, "eventsUpdate": [["mcp.servers:status-changed", {"serverId": "fake", "status": {"serverId": "fake", "state": "stopped"}}], ["mcp.servers:status-changed", {"serverId": "fake", "status": {"serverId": "fake", "state": "running", "pid": "<n>", "toolCount": 2, "startedAt": "<n>"}}]], "restartedPid": true' "$mcpo"
check 'the health sweep restarts a killed stdio server' '"healthRestart": {"serverId": "fake", "state": "running", "pid": "<n>", "toolCount": 2, "startedAt": "<n>"}' "$mcpo"
check 'an http server is probed with a streamable-HTTP handshake (session id, negotiated version, SSE tools/list, DELETE)' '"createHttp": {"server": {"id": "remote", "transport": "http", "url": "<base>/mcp?token=q", "enabled": true, "headers": {"X-Key": "********"}, "name": "remote"}}, "restartHttp": {"status": {"serverId": "remote", "state": "running", "toolCount": 3, "startedAt": "<n>"}}, "seen": [["/mcp?token=q", "initialize", null, null, null], ["/mcp?token=q", "notifications/initialized", null, "s-1", "2025-06-18"], ["/mcp?token=q", "tools/list", null, "s-1", "2025-06-18"], ["/mcp?token=q", "DELETE", null, "s-1", null]]' "$mcpo"
check '401 is auth_required; a stored OAuth bag adds Authorization; mcp.oauth.* answer presence only' '"authRequired": {"status": {"serverId": "authed", "state": "auth_required", "lastError": "internal error: authentication failed (HTTP 401) \u2014 authenticate or check configured credentials"}}, "oauthSet": {"serverId": "authed", "value": "********"}, "authOk": {"status": {"serverId": "authed", "state": "running", "toolCount": 3, "startedAt": "<n>"}}' "$mcpo"
check 'mcp.oauth.* answer presence only' '"oauth": [{"tokens": [{"serverId": "authed", "value": "********"}]}, {"serverId": "authed", "value": "********"}, {"serverId": "none", "value": null}, {"success": true}, {"tokens": []}, [-32602, "serverId is required", {"code": "invalid-params"}]]' "$mcpo"
check 'sse probe, unreachable (URL scrubbed), 5xx, non-JSON and 404 endpoints, a missing stdio command' '"sse": {"status": {"serverId": "sse1", "state": "running", "startedAt": "<n>"}}, "unreachable": {"status": {"serverId": "bad", "state": "error", "lastError": "internal error: unreachable from daemon host: http://127.0.0.1:9/x"}}, "boom": {"status": {"serverId": "boom", "state": "error", "lastError": "internal error: server error (HTTP 500)"}}, "notjson": {"status": {"serverId": "notjson", "state": "error", "lastError": "internal error: invalid JSON-RPC response: expected value at line 1 column 1"}}, "missing": {"status": {"serverId": "missing", "state": "error", "lastError": "internal error: unexpected HTTP 404 from server"}}, "spawnFail": {"status": {"serverId": "nocmd", "state": "error", "lastError": "internal error: /nonexistent/mcp-server: No such file or directory (os error 2)"}}' "$mcpo"
check 'per-workspace toggle: workspaceDisabled, list scope and workspace:updated; global toggle off writes mcp.disabledServers; delete' '"wsToggle": {"status": {"serverId": "remote", "state": "running", "toolCount": 3, "startedAt": "<n>"}, "workspaceDisabled": true}, "wsList": [["authed", false], ["bad", false], ["boom", false], ["fake", false], ["missing", false], ["nocmd", false], ["notjson", false], ["remote", true], ["sse1", false]], "wsEvents": [["workspace:updated", {"workspaceId": "<ws>", "changes": {"mcpServerToggled": {"serverId": "remote", "workspaceDisabled": true}}}]], "toggleOff": {"status": {"serverId": "fake", "state": "stopped"}}, "disabledSetting": [["fake"]], "delete": [{"success": true}, [-32602, "mcp server not found: fake", {"code": "not-found"}]]' "$mcpo"
check 'mcp.testConnection maps HTTP status (2xx-4xx connected, 401 auth_required, 5xx error, unreachable)' '"test": {"ok": {"status": "connected", "statusCode": 200}, "notFound": {"status": "connected", "statusCode": 404}, "auth": {"status": "auth_required", "statusCode": 401, "errorMessage": "authentication required (HTTP 401) \u2014 check configured headers"}, "authHeader": {"status": "connected", "statusCode": 200}, "boom": {"status": "error", "statusCode": 500, "errorMessage": "server error (HTTP 500)"}, "unreachable": {"status": "error", "errorMessage": "unreachable from daemon host: http://127.0.0.1:9/"}}' "$mcpo"
check 'mcp.servers errors follow intentd'\''s router mapping' '"errors": {"noConfig": [-32602, "Missing required parameter: config", {"code": "invalid-params"}], "notObject": [-32602, "config must be an object", {"code": "invalid-params"}], "transport": [-32602, "invalid transport: ws", {"code": "invalid-params"}], "noCommand": [-32602, "stdio server requires a non-empty command", {"code": "invalid-params"}], "noUrl": [-32602, "sse server requires a url", {"code": "invalid-params"}], "placeholder": [-32602, "env.A must not be the redaction placeholder", {"code": "invalid-params"}], "pluginId": [-32602, "mcp server plugin:p/s comes from plugin `p`; change the plugin instead", {"code": "invalid-params"}], "reserved": [-32602, "invalid params: mcp server ids starting with `plugin:` are reserved", {"code": "invalid-params"}], "updateMissing": [-32602, "mcp server not found: nope", {"code": "not-found"}], "deleteMissing": [-32602, "mcp server not found: nope", {"code": "not-found"}], "restartMissing": [-32602, "mcp server not found: nope", {"code": "not-found"}], "statusMissing": [-32602, "mcp server not found: nope", {"code": "not-found"}], "toggleNoFlag": [-32602, "enabled is required", {"code": "invalid-params"}], "toggleBadWs": [-32602, "workspaceId must be a non-empty string", {"code": "invalid-params"}], "toggleUnknownWs": [-32602, "workspace nope", {"code": "not-found"}], "testNoUrl": [-32602, "Missing required parameter: url", {"code": "invalid-params"}], "testBlank": [-32602, "url is required", {"code": "invalid-params"}], "oauthNoBag": [-32602, "Missing required parameter: tokenBag", {"code": "invalid-params"}]}' "$mcpo"
check 'a plugin server is derived (plugin-exec launcher, PLUGIN_ROOT / PLUGIN_DATA), read-only, switched by mcp.disabledServers, removed with its plugin' '"pluginDefinition": [-32602, "mcp server plugin:mcpkit/fake comes from plugin `mcpkit`; change the plugin instead", {"code": "invalid-params"}], "pluginToggle": ["stopped", [false]]' "$mcpo"
check 'an expired OAuth bag is refreshed (form POST to its token endpoint) before the probe' '"refreshed": ["running", [["/token", ["client_id=c", "grant_type=refresh_token", "refresh_token=r1"], "application/x-www-form-urlencoded", null, null]]]' "$mcpo"
check 'a plugin stdio server runs through plugin-exec in its plugin folder' '"pluginServer": ["running", 2, ""]' "$mcpo"
check 'uninstalling the plugin stops its server' '"pluginGone": [[-32602, "mcp server not found: plugin:mcpkit/fake", {"code": "not-found"}], ["running", "stopped"' "$mcpo"

# ---- @@@task conversion (§5.4) ----
bp="$(python3 -I "$root/scripts/blockprobe.py" "$sock" 2>&1 || true)"
check "note.create converts @@@task blocks into child task notes, with header warnings" \
  '"created": {"convertedCount": 2, "createdTasks": [{"key": "a", "title": "First **task**", "noteId": "C1"}, {"title": "Second", "noteId": "C2"}], "warnings": ["task block \"Second\": unknown attribute `bogus` on task block header"]}' "$bp"
check "each fence becomes a linked checkbox; a block without a title is removed" \
  '"content": "Intro\n- [ ] [First **task**](intent://local/task/C1)\n- [ ] [Second](intent://local/task/C2)\n<!-- invalid-task-block-removed -->", "rev": 1' "$bp"
check "conversion events: the parent's note:created first (intentd sent it last), children, seeded relations, then note:updated" \
  '"events": [["note:created", "P"], ["note:created", "C1"], ["task:created", "C1"], ["note:created", "C2"], ["task:created", "C2"], ["note:updated", "C2"], ["task:ready-tasks-changed", null], ["note:updated", "P"]]' "$bp"
check "an idempotent note.create replays the converted result" '"replay": true' "$bp"
check "a child is a not_started task under the parent with title stripped, body, effort and peerOrder" \
  '"child": {"title": "First task", "parentId": "P", "content": "# First **task**\n\nDo it.", "task": {"status": "not_started", "estimatedEffort": "small", "peerOrder": 100}}, "second": {"dependsOn": ["C1"], "peerOrder": 200}' "$bp"
check "a block titled like an existing child reuses it and warns that effort= is ignored" \
  '"reuse": {"convertedCount": 0, "createdTaskNoteIds": [], "warnings": ["task block \"Second\": effort= ignored — a task note with this title already exists and its estimate is preserved"]}, "reuseTail": "- [ ] [Second](intent://local/task/C2)"' "$bp"
check "task.convertBlocks without blocks converts nothing" '"nothing": {"ok": true, "convertedCount": 0, "createdNoteIds": [], "createdTasks": [], "warnings": []}' "$bp"
check "note.setContent converts and reports an unresolved relation as a warning" \
  '"setContent": {"convertedCount": 1, "warnings": ["task block \"Third\": dependsOn reference \"nope\" does not match a sibling block key, a sibling block title, or an existing task note id; edge skipped"], "rev": 5}' "$bp"
check "note.update converts and returns the converted note" '"update": {"content": "- [ ] [Sub](intent://local/task/SUB)", "rev": 2}' "$bp"

# ---- Truncated note reads and bounded reads (§5.2) ----
notes() { python3 -I "$root/scripts/noteprobe.py" "$sock" "$@" 2>&1 || true; }
check "client.hello advertises noteTruncatedRead and boundedReads" '"capabilities":{"noteTruncatedRead":1,"boundedReads":1}' "$(call client.hello '{}')"
fx="$(notes fixtures "$root/scripts/fixtures/truncated-read.json")"
# note.get serves at least one character (intentd's note_get_row), so the one vector whose first
# character is longer than the limit comes back whole, as intentd serves it.
check "note.get maxContentBytes matches the protocol cut vectors (13 cases)" \
  '"cases": 13, "failed": [{"id": "first-char-longer-than-limit", "got": {"content": "😀"}}]' "$fx"
check "invalid maxContentBytes values are invalid-params" '"maxErrors": ["maxContentBytes must be a positive integer"]' "$fx"
check "invalid baseContentBytes values are invalid-params on setContent and update" '"baseErrors": ["baseContentBytes must be a non-negative integer"]' "$fx"
bd="$(notes bounded)"
check "a note over the read budget is served cut, and the offset walk rebuilds it byte for byte" '"reads": 2, "rebuilt": true' "$bd"
check "a cut row ends with contentTruncated, contentBytes, contentOffset, nextContentOffset" \
  '"firstKeys": ["contentTruncated", "contentBytes", "contentOffset", "nextContentOffset"], "firstOffsets": [0, ' "$bd"
check "maxContentBytes still caps a contentOffset read" '"capped": {"contentOffset": 10, "nextContentOffset": 80, "contentBytes": 800000, "len": 70}' "$bd"
check "a contentOffset inside a character is invalid-params" '"midChar": "contentOffset (1) is not a character boundary inside the note content (800000 bytes)"' "$bd"
check "a contentOffset at the end is invalid-params" '"pastEnd": "contentOffset (800000) is not a character' "$bd"
check "contentOffset 0 is invalid-params" '"zero": "contentOffset must be a positive integer"' "$bd"
check "a small note read from an offset is marked" '"smallOffset": {"content": "ort\n", "contentTruncated": true, "contentBytes": 6, "contentOffset": 2, "nextContentOffset": null}' "$bd"
check "setContent to a cut note needs baseContentBytes" '"guardSet": {"code": "content-base-required", "contentBytes": 800000}' "$bd"
check "note.update content to a cut note needs baseContentBytes" '"guardUpdate": {"code": "content-base-required", "contentBytes": 800000}' "$bd"
check "metadata updates and guarded writes to a cut note go through" '"metadataUnguarded": true, "guardedWrite": 3}' "$bd"
ls_="$(notes listing)"
check "note.list pages with limit and nextToken, each note once" '"walk": true, "count": 6, "pages": 3' "$ls_"
check "a nextToken from another workspace or garbage is invalid" '"otherWorkspace": "invalid nextToken", "garbage": "invalid nextToken"' "$ls_"
check "empty nextToken and limit 0 are invalid-params" '"emptyToken": "nextToken must be a non-empty string", "zeroLimit": "limit must be a positive integer"' "$ls_"
check "a page stops at the byte budget" '"budgetRows": 2, "budgetNext": true' "$ls_"
check "a first row over the budget is served cut" '"hugeRow": {"contentTruncated": true, "contentBytes": 600000}, "hugeRowTight": true, "hugeFits": true' "$ls_"
check "slim rows have intentd's key order (updatedAt takes content's place)" '"slimKeys": ["id", "workspaceId", "title", "updatedAt", "contentType"]' "$ls_"
check "note.list without workspaceId says so" '"noWorkspace": "workspaceId is required"' "$ls_"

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
check "workspace, spec seed and note mutations arrive in order" \
  '"events": "workspace:created,note:created:create,note:created:create,note:updated:update,note:deleted:delete"' "$flow"
check "events.event carries exactly type/workspaceId/id/timestamp/actor/data, a UUIDv7 id and the system actor" \
  '"shape": "ok"' "$flow"
check "workspace:created carries workspaceId and workspace" '"workspacePayload": true' "$flow"
check "note events carry noteId, title and action" '"noteData": {"noteId": "' "$flow"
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
ch="$(events channel)"
check "note.subscribe acks before its snapshot" '"ackFirst": true' "$ch"
check "the seq-0 snapshot is the first note.list page with nextToken" '"snapshot": {"kind": "snapshot", "seq": 0, "rows": 2, "hasNext": true}, "pagedRest": 1' "$ch"
check "note events become ordered deltas: added, updated, removedIds" '"deltas": [[1, "delta", "added"], [2, "delta", "updated"], [3, "delta", "removedIds"]], "removed": true' "$ch"
check "a slim channel serves contentPreview rows" '"slimKeys": ["contentPreview", "contentLength"]' "$ch"
check "maxContentBytes cuts channel rows" '"cutRow": {"content": "abc", "contentTruncated": true, "contentBytes": 6}' "$ch"
check "note.unsubscribe stops the channel" '"unsubscribe": {"success": true}, "afterUnsubscribe": null' "$ch"
check "events.unsubscribe also removes a channel subscription" '"eventsUnsubscribeRemovesChannel": {"success": true}' "$ch"
check "note.subscribe validates its params before the ack" '"errors": ["workspaceId is required", "projection must be \"slim\" or \"full\"", "limit must be a positive integer", "maxContentBytes must be a positive integer"]' "$ch"
check "another connection cannot unsubscribe it" '"success": false' "$(events foreign)"
check "empty eventTypes is invalid-params" '"code": "invalid-params"' "$(events call events.subscribe '{"eventTypes":[]}')"
check "missing eventTypes is invalid-params" 'eventTypes must be a non-empty array' "$(events call events.subscribe '{}')"
check "eventTypes with no strings is invalid-params (intentd subscribed to everything)" 'eventTypes must be a non-empty array' "$(events call events.subscribe '{"eventTypes":[1]}')"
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
check "selected port is persisted in config.toml" "port = $port" "$(cat "$data/config.toml")"
check "token is 64 hex chars" 'ok' "$([[ "$token" =~ ^[0-9a-f]{64}$ ]] && echo ok)"
check "secret and key files are 0600" '600 600' "$(stat -c %a "$data/.secrets.json" "$data/ws-key.pem" | tr '\n' ' ')"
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
