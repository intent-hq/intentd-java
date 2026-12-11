#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
  printf 'usage: %s <stub.sh> <uber.jar> <output-exe>\n' "$0" >&2
  exit 2
fi

stub=$1
jar=$2
out=$3

[ -f "$stub" ] || { printf 'build-portable: missing stub: %s\n' "$stub" >&2; exit 1; }
[ -f "$jar" ] || { printf 'build-portable: missing uber jar: %s\n' "$jar" >&2; exit 1; }

mkdir -p "$(dirname "$out")"
tmp="${out}.tmp.$$"
trap 'rm -f "$tmp"' EXIT INT TERM HUP

cat "$stub" "$jar" > "$tmp"
chmod +x "$tmp"
mv "$tmp" "$out"
trap - EXIT INT TERM HUP
