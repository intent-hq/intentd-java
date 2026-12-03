#!/usr/bin/env bash
# Fail when any Java source differs from `ja fmt` output. Maven runs this in the validate phase;
# fix a failure with `ja fmt`. Set JFMT to a jfmt binary to override the one next to `ja`.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

jfmt="${JFMT:-}"
if [[ -z "$jfmt" ]]; then
  ja="$(command -v ja || true)"
  [[ -n "$ja" ]] || { echo "check-fmt: ja is not on PATH; install ja or set JFMT (skip: -Dfmt.skip)" >&2; exit 2; }
  jfmt="$(dirname "$(readlink -f "$ja")")/jfmt"
fi
[[ -x "$jfmt" ]] || { echo "check-fmt: jfmt not found at $jfmt" >&2; exit 2; }

mapfile -d '' files < <(find src -name '*.java' -print0 | sort -z)
((${#files[@]})) || exit 0

if ! "$jfmt" --check "${files[@]}"; then
  # ja fmt may skip just-edited files on its first run; run it again if files stay unformatted.
  echo "check-fmt: run 'ja fmt' in $root to format the files above (src/test: 'ja -p dev.intentapp:intentd-java/test fmt')" >&2
  exit 1
fi
echo "check-fmt: ${#files[@]} Java files formatted"
