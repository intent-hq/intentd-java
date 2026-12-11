#!/bin/sh
set -eu

if [ "$#" -ne 3 ] && [ "$#" -ne 5 ]; then
  printf 'usage: %s <stub.sh> <uber.jar> <output-exe> [<stub.cmd> <output-cmd>]\n' "$0" >&2
  exit 2
fi

stub=$1
jar=$2
out=$3
stub_cmd=${4:-}
out_cmd=${5:-}

[ -f "$stub" ] || { printf 'build-portable: missing stub: %s\n' "$stub" >&2; exit 1; }
[ -f "$jar" ] || { printf 'build-portable: missing uber jar: %s\n' "$jar" >&2; exit 1; }
if [ -n "$stub_cmd" ]; then
  [ -f "$stub_cmd" ] || { printf 'build-portable: missing cmd stub: %s\n' "$stub_cmd" >&2; exit 1; }
fi

tmp_unix=""
tmp_cmd=""
cleanup() {
  [ -n "$tmp_unix" ] && rm -f "$tmp_unix"
  [ -n "$tmp_cmd" ] && rm -f "$tmp_cmd"
}
trap cleanup EXIT INT TERM HUP

mkdir -p "$(dirname "$out")"
tmp_unix="${out}.tmp.$$"
tr -d '\r' < "$stub" > "$tmp_unix"
cat "$jar" >> "$tmp_unix"
chmod +x "$tmp_unix"
mv "$tmp_unix" "$out"
tmp_unix=""

if [ -n "$stub_cmd" ]; then
  mkdir -p "$(dirname "$out_cmd")"
  tmp_cmd="${out_cmd}.tmp.$$"
  # Keep the heredoc opener and terminator LF for POSIX sh while giving cmd.exe CRLF inside.
  tr -d '\r' < "$stub_cmd" | awk '
    NR == 1 { printf "%s\n", $0; next }
    $0 == "WIN_EOF" { printf "%s\n", $0; next }
    { printf "%s\r\n", $0 }
  ' > "$tmp_cmd"
  tr -d '\r' < "$stub" >> "$tmp_cmd"
  cat "$jar" >> "$tmp_cmd"
  chmod +x "$tmp_cmd"
  mv "$tmp_cmd" "$out_cmd"
  tmp_cmd=""
fi

trap - EXIT INT TERM HUP
