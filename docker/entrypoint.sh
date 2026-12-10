#!/usr/bin/env bash
set -euo pipefail

JAVA="${INTENTD_JAVA_BIN:-/opt/jdk-28/bin/java}"
JAR="${INTENTD_JAR_BIN:-/opt/jdk-28/bin/jar}"
NATIVE_JAR="/tmp/native-cp.jar"
if [ -d /opt/intentd-java/native-cp ] && [ ! -f "$NATIVE_JAR" ]; then
  "$JAR" cf "$NATIVE_JAR" -C /opt/intentd-java/native-cp .
fi
CP="$NATIVE_JAR:/opt/intentd-java/app.jar:/opt/intentd-java/lib/*"
DATA_DIR="${INTENTD_JAVA_DATA_DIR:-/data/intentd}"
JAR_HASH=$(sha256sum /opt/intentd-java/app.jar | cut -c1-12)
AOT_CACHE="$DATA_DIR/intentd-jdk28-${JAR_HASH}.aot"

mkdir -p "$DATA_DIR"

if [ ! -f "$AOT_CACHE" ]; then
  echo "[leyden] Training AOT cache at $AOT_CACHE..."
  TRAIN_DIR=$(mktemp -d /tmp/aot-train.XXXXXX)
  TMP_AOT="/tmp/intentd.$$.aot"
  "$JAVA" --enable-native-access=ALL-UNNAMED \
    -XX:+UseZGC \
    -XX:AOTCacheOutput="$TMP_AOT" \
    -cp "$CP" \
    dev.intentapp.intentd.Main --data-dir "$TRAIN_DIR" serve >/tmp/aot-train.log 2>&1 &
  TPID=$!
  for _ in $(seq 1 600); do
    if [ -S "$TRAIN_DIR/intentd.sock" ]; then
      break
    fi
    sleep 0.05
  done
  "$JAVA" --enable-native-access=ALL-UNNAMED -cp "$CP" dev.intentapp.intentd.Main --data-dir "$TRAIN_DIR" status >/dev/null 2>&1 || true
  "$JAVA" --enable-native-access=ALL-UNNAMED -cp "$CP" dev.intentapp.intentd.Main --data-dir "$TRAIN_DIR" pair >/dev/null 2>&1 || true
  kill -TERM "$TPID" 2>/dev/null || true
  wait "$TPID" 2>/dev/null || true
  rm -rf "$TRAIN_DIR"
  if [ -s "$TMP_AOT" ]; then
    rm -f "$DATA_DIR"/intentd-jdk28-*.aot
    mv -f "$TMP_AOT" "$AOT_CACHE"
    echo "[leyden] AOT cache ready: $(ls -lh "$AOT_CACHE")"
  else
    echo "[leyden] WARNING: AOT training did not produce $TMP_AOT; continuing without AOT cache"
    tail -n 20 /tmp/aot-train.log || true
    rm -f "$TMP_AOT"
  fi
fi

export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"
AOT_ARGS=()
if [ -f "$AOT_CACHE" ]; then
  AOT_ARGS=(-XX:AOTCache="$AOT_CACHE")
fi

exec "$JAVA" --enable-native-access=ALL-UNNAMED \
  -XX:+UseZGC \
  -Xmx"${INTENTD_MAX_HEAP:-512m}" \
  -XX:SoftMaxHeapSize="${INTENTD_SOFT_MAX_HEAP:-128m}" \
  "${AOT_ARGS[@]}" \
  -XX:TrimNativeHeapInterval=60000 \
  -XX:NativeMemoryTracking=summary \
  -XX:ZUncommitDelay=10 \
  -cp "$CP" \
  dev.intentapp.intentd.Main --data-dir "$DATA_DIR" "${@:-serve}"
