#!/bin/sh
# Builds QuickJS-ng (the sources rquickjs-sys 0.14.0 bundles) plus the FFM shim
# into the class-path resource JsEngine extracts at run time. Rebuilds only
# when a source is newer than the library.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out_root=$1
case "$(uname -m)" in
  x86_64|amd64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  *) arch=$(uname -m) ;;
esac
out="$out_root/dev/intentapp/intentd/native/libintentjs-linux-$arch.so"
mkdir -p "$(dirname "$out")"
if [ -f "$out" ] && [ -z "$(find "$here/quickjs" "$here/quickjs-shim" -newer "$out" -type f 2>/dev/null | head -1)" ]; then
  exit 0
fi
${CC:-cc} -O2 -fPIC -shared -D_GNU_SOURCE -I"$here/quickjs" -o "$out" \
  "$here/quickjs/libregexp.c" "$here/quickjs/libunicode.c" "$here/quickjs/quickjs.c" "$here/quickjs/dtoa.c" \
  "$here/quickjs-shim/qjs_shim.c" -lm -lpthread
