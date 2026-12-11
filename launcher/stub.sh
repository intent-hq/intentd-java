#!/bin/sh
set -eu

JAVA_VERSION="${INTENTD_JAVA_VERSION:-25}"
IMAGE_TYPE="${INTENTD_JAVA_IMAGE_TYPE:-jre}"

die() {
  printf 'intentd-java: %s\n' "$*" >&2
  exit 1
}

log() {
  printf 'intentd-java: %s\n' "$*" >&2
}

resolve_self() {
  _p=$1
  case "$_p" in
    */*) ;;
    *)
      _found=$(command -v -- "$_p" 2>/dev/null || true)
      [ -n "$_found" ] && _p=$_found
      ;;
  esac
  while [ -L "$_p" ]; do
    _dir=$(CDPATH='' cd -- "$(dirname -- "$_p")" && pwd -P)
    _link=$(readlink "$_p")
    case "$_link" in
      /*) _p=$_link ;;
      *) _p="$_dir/$_link" ;;
    esac
  done
  _dir=$(CDPATH='' cd -- "$(dirname -- "$_p")" && pwd -P)
  printf '%s/%s\n' "$_dir" "$(basename -- "$_p")"
}

is_musl() {
  for _f in /lib/ld-musl-*.so.1 /usr/lib/ld-musl-*.so.1; do
    [ -e "$_f" ] && return 0
  done
  if command -v ldd >/dev/null 2>&1; then
    if ldd --version 2>&1 | grep -qi musl; then
      return 0
    fi
  fi
  return 1
}

detect_platform() {
  _uname_s=$(uname -s)
  case "$_uname_s" in
    Linux)
      if is_musl; then
        OS="alpine-linux"
      else
        OS="linux"
      fi
      ;;
    Darwin)
      OS="mac"
      ;;
    *)
      die "unsupported operating system: $_uname_s"
      ;;
  esac

  _uname_m=$(uname -m)
  case "$_uname_m" in
    x86_64|amd64) ARCH="x64" ;;
    aarch64|arm64) ARCH="aarch64" ;;
    *) die "unsupported CPU architecture: $_uname_m" ;;
  esac
}

find_java_in() {
  if [ -x "$1/bin/java" ]; then
    printf '%s\n' "$1/bin/java"
    return 0
  fi
  if [ -x "$1/Contents/Home/bin/java" ]; then
    printf '%s\n' "$1/Contents/Home/bin/java"
    return 0
  fi
  return 1
}

download_file() {
  _url=$1
  _dest=$2
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 --retry-delay 1 -o "$_dest" "$_url"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$_dest" "$_url"
  else
    die "need curl or wget to download Java $JAVA_VERSION"
  fi
}

download_text() {
  _url=$1
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 --retry-delay 1 "$_url"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO- "$_url"
  else
    die "need curl or wget to download Java $JAVA_VERSION"
  fi
}

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$1" | awk '{print $NF}'
  else
    die "need sha256sum, shasum, or openssl to verify the JVM archive"
  fi
}

find_extracted_home() {
  _unpack=$1
  for _cand in "$_unpack"/*; do
    [ -d "$_cand" ] || continue
    if [ -x "$_cand/bin/java" ] || [ -x "$_cand/Contents/Home/bin/java" ]; then
      printf '%s\n' "$_cand"
      return 0
    fi
  done
  if [ -x "$_unpack/bin/java" ] || [ -x "$_unpack/Contents/Home/bin/java" ]; then
    printf '%s\n' "$_unpack"
    return 0
  fi
  return 1
}

install_jvm() {
  CACHE_BASE="${INTENTD_JAVA_CACHE_DIR:-${XDG_CACHE_HOME:-${HOME:-/tmp}/.cache}/intentd-java/jvm}"
  INSTALL_DIR="$CACHE_BASE/temurin-${JAVA_VERSION}-${IMAGE_TYPE}-${OS}-${ARCH}"

  if JAVA_BIN=$(find_java_in "$INSTALL_DIR"); then
    return 0
  fi

  mkdir -p "$CACHE_BASE"
  LOCK_DIR="${INSTALL_DIR}.lock"
  STAGE_DIR=""

  cleanup() {
    [ -n "$STAGE_DIR" ] && rm -rf "$STAGE_DIR"
    [ -d "$LOCK_DIR" ] && rm -rf "$LOCK_DIR"
  }

  _waited=0
  while ! mkdir "$LOCK_DIR" 2>/dev/null; do
    if JAVA_BIN=$(find_java_in "$INSTALL_DIR"); then
      return 0
    fi
    if [ -f "$LOCK_DIR/pid" ]; then
      _holder=$(cat "$LOCK_DIR/pid" 2>/dev/null || true)
      if [ -n "$_holder" ] && ! kill -0 "$_holder" 2>/dev/null; then
        rm -rf "$LOCK_DIR"
        continue
      fi
    fi
    _waited=$((_waited + 1))
    if [ "$_waited" -ge 120 ]; then
      die "timed out waiting for JVM install lock: $LOCK_DIR"
    fi
    sleep 1
  done

  printf '%s\n' "$$" > "$LOCK_DIR/pid"
  trap cleanup EXIT INT TERM HUP

  if JAVA_BIN=$(find_java_in "$INSTALL_DIR"); then
    rm -rf "$LOCK_DIR"
    trap - EXIT INT TERM HUP
    return 0
  fi

  STAGE_DIR="$CACHE_BASE/.stage-${OS}-${ARCH}-$$"
  rm -rf "$STAGE_DIR"
  mkdir -p "$STAGE_DIR/unpack"

  if [ -n "${INTENTD_JVM_DOWNLOAD_URL:-}" ]; then
    BIN_URL="$INTENTD_JVM_DOWNLOAD_URL"
    EXPECTED_SHA="${INTENTD_JVM_SHA256:-}"
  else
    META_URL="https://api.adoptium.net/v3/assets/latest/${JAVA_VERSION}/hotspot?os=${OS}&architecture=${ARCH}&image_type=${IMAGE_TYPE}&vendor=eclipse"
    META=$(download_text "$META_URL")
    PKG_META=$(printf '%s\n' "$META" | tr '{},' '\n\n\n' | awk '/"package"[[:space:]]*:/ { p=1; next } p { print }')
    BIN_URL=$(printf '%s\n' "$PKG_META" | sed -n 's/.*"link"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
    EXPECTED_SHA=$(printf '%s\n' "$PKG_META" | sed -n 's/.*"checksum"[[:space:]]*:[[:space:]]*"\([0-9a-fA-F]\{64\}\)".*/\1/p' | head -n 1)
    [ -n "$BIN_URL" ] || die "failed to resolve JVM download URL from $META_URL"
    [ -n "$EXPECTED_SHA" ] || die "failed to resolve JVM SHA-256 checksum from $META_URL"
  fi

  log "installing Java ${JAVA_VERSION} (${IMAGE_TYPE}, ${OS}/${ARCH}) into ${INSTALL_DIR}..."
  ARCHIVE="$STAGE_DIR/jvm.tar.gz"
  download_file "$BIN_URL" "$ARCHIVE"

  if [ -n "$EXPECTED_SHA" ]; then
    ACTUAL_SHA=$(sha256_file "$ARCHIVE" | tr 'A-Z' 'a-z')
    NORM_EXPECTED=$(printf '%s' "$EXPECTED_SHA" | tr 'A-Z' 'a-z')
    if [ "$ACTUAL_SHA" != "$NORM_EXPECTED" ]; then
      die "JVM checksum mismatch (expected $NORM_EXPECTED, got $ACTUAL_SHA)"
    fi
  fi

  tar -xzf "$ARCHIVE" -C "$STAGE_DIR/unpack"
  EXTRACTED_HOME=$(find_extracted_home "$STAGE_DIR/unpack") || die "downloaded archive did not contain bin/java"

  rm -rf "$INSTALL_DIR"
  mv "$EXTRACTED_HOME" "$INSTALL_DIR"
  rm -rf "$STAGE_DIR" "$LOCK_DIR"
  STAGE_DIR=""
  trap - EXIT INT TERM HUP

  JAVA_BIN=$(find_java_in "$INSTALL_DIR") || die "installed JVM is missing bin/java in $INSTALL_DIR"
}

SELF=$(resolve_self "$0")

if [ -n "${INTENTD_JAVA_BIN:-}" ]; then
  [ -x "$INTENTD_JAVA_BIN" ] || die "INTENTD_JAVA_BIN is not executable: $INTENTD_JAVA_BIN"
  JAVA_BIN="$INTENTD_JAVA_BIN"
else
  detect_platform
  install_jvm
fi

# shellcheck disable=SC2086
exec "$JAVA_BIN" --enable-native-access=ALL-UNNAMED "-Dintentd.executable=$SELF" ${INTENTD_JVM_OPTS:-} -jar "$SELF" "$@"
exit 127
