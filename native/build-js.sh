#!/bin/sh
# Builds QuickJS-ng (the sources rquickjs-sys 0.14.0 bundles) plus the FFM shim
# into the class-path resource JsEngine extracts at run time. Rebuilds only
# when a source is newer than the library. Set TARGET_OS, TARGET_ARCH, CC, and
# CFLAGS to cross-build a specific platform target.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out_root=$1
target_os=${TARGET_OS:-}
if [ -z "$target_os" ]; then
  case "$(uname -s)" in
    Linux) target_os=linux ;;
    Darwin) target_os=macos ;;
    *) target_os=$(uname -s | tr 'A-Z' 'a-z') ;;
  esac
fi
case "$target_os" in
  linux) os=linux; ext=so; shared_flag=-shared ;;
  macos|darwin) os=macos; ext=dylib; shared_flag=-dynamiclib ;;
  *) os=$target_os; ext=so; shared_flag=-shared ;;
esac
target_arch=${TARGET_ARCH:-$(uname -m)}
case "$target_arch" in
  x86_64|amd64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  *) arch=$target_arch ;;
esac
out_dir="$out_root/dev/intentapp/intentd/native"
out="$out_dir/libintentjs-$os-$arch.$ext"
mkdir -p "$out_dir"
if [ -z "${TARGET_OS:-}" ] && [ -z "${TARGET_ARCH:-}" ] && [ -d "$here/prebuilt" ]; then
  for pre in "$here/prebuilt"/libintentjs-*; do
    [ -f "$pre" ] && cp -f "$pre" "$out_dir/"
  done
fi
if [ -f "$out" ] && [ -z "$(find "$here/quickjs" "$here/quickjs-shim" -newer "$out" -type f 2>/dev/null | head -1)" ]; then
  exit 0
fi
# shellcheck disable=SC2086
${CC:-cc} -O2 -fPIC ${CFLAGS:-} "$shared_flag" -D_GNU_SOURCE -I"$here/quickjs" -o "$out" \
  "$here/quickjs/libregexp.c" "$here/quickjs/libunicode.c" "$here/quickjs/quickjs.c" "$here/quickjs/dtoa.c" \
  "$here/quickjs-shim/qjs_shim.c" -lm -lpthread
