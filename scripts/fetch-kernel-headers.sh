#!/usr/bin/env bash
#
# fetch-kernel-headers.sh — vendor the minimal set of Linux uapi headers
# that the ABI generator (internal/kernelabi/gen) parses into Go constants.
#
# The headers are vendored from the kernel stable tree at a pinned tag
# (see KERNEL_TAG), so generated constants always refer to a reproducible
# upstream snapshot instead of drifting silently with hand edits.
#
# Why the stable tree (gregkh/linux) and not torvalds/linux: the tag
# v7.2.11 is a stable point release; it exists in the stable tree
# (commit 8316c24e...) but not in mainline. The running unibench host
# runs kernel 7.2.11-200.fc44 (Fedora), which is built from this tag.
#
# Usage:
#   scripts/fetch-kernel-headers.sh          # fetch (idempotent)
#   scripts/fetch-kernel-headers.sh --force  # re-fetch even if present
#   scripts/fetch-kernel-headers.sh --check  # verify checksums, no download
#
set -euo pipefail

cd "$(dirname "$0")/.."

# --- pinned upstream snapshot (single source of truth for the version) ---
KERNEL_TAG="v7.2.11"
MIRROR="https://raw.githubusercontent.com/gregkh/linux"
UAPI_DIR="include/uapi"
OUT_DIR="internal/kernelabi/headers"

# The minimal self-contained subset: every header below inlines (via
# _IOC / enum) all the constants the Go side needs. The generator only
# parses #define and enum blocks, so the inclusions these files carry
# (linux/types.h, asm-generic/ioctl.h, ...) are only needed for C
# compilation elsewhere, not for the pure-Go parse — but we still vendor
# linux/types.h since virtio_types.h references __virtioX types that are
# typedefs in it.
HEADERS=(
  "linux/vduse.h"
  "linux/io_uring.h"
  "linux/virtio_blk.h"
  "linux/virtio_ids.h"
  "linux/virtio_ring.h"
  "linux/virtio_config.h"
  "linux/virtio_types.h"
  "linux/nbd-netlink.h"
  "linux/nbd.h"
  "linux/genetlink.h"
  "linux/netlink.h"
  "linux/types.h"
)

FORCE=0
CHECK_ONLY=0
for arg in "$@"; do
  case "$arg" in
    --force) FORCE=1 ;;
    --check) CHECK_ONLY=1 ;;
    -h|--help)
      sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

need() { command -v "$1" >/dev/null || { echo "need: $1" >&2; exit 1; }; }
need curl
need shasum

fetch_file() { # $1 = path under include/uapi, $2 = destination
  local url="$MIRROR/$KERNEL_TAG/$UAPI_DIR/$1"
  local dest="$2"
  local tmp="${dest}.tmp.$$"
  echo "fetching $url"
  if ! curl -fsSL --retry 3 -o "$tmp" "$url"; then
    rm -f "$tmp"
    echo "FAILED: $url (is the tag $KERNEL_TAG in $MIRROR?)" >&2
    exit 1
  fi
  mv "$tmp" "$dest"
}

verify_all() {
  local ok=1
  while IFS= read -r line; do
    local sum file
    sum="${line%% *}"
    file="${line#* }"
    file="${file#* }"   # tolerate 2 spaces (shasum default)
    if [ ! -f "$file" ]; then
      echo "  missing: $file"; ok=0; continue
    fi
    local actual
    actual=$(shasum -a 256 "$file" | cut -d' ' -f1)
    if [ "$actual" != "$sum" ]; then
      echo "  MISMATCH: $file"; ok=0
    fi
  done < "$OUT_DIR/SHA256SUMS"
  return $((1 - ok))
}

if [ "$CHECK_ONLY" = 1 ]; then
  if [ ! -f "$OUT_DIR/SHA256SUMS" ]; then
    echo "no $OUT_DIR/SHA256SUMS yet — run fetch first" >&2
    exit 1
  fi
  echo "verifying vendored headers ($OUT_DIR/SHA256SUMS)"
  if verify_all; then echo "OK: all vendored headers match"; else echo "FAILED" >&2; exit 1; fi
  exit 0
fi

# Idempotency: if the pinned VERSION matches, every listed header is
# present, and checksums verify, skip.
all_present() {
  for h in "${HEADERS[@]}"; do
    [ -f "$OUT_DIR/$h" ] || { echo "  missing: $h"; return 1; }
  done
}
if [ -f "$OUT_DIR/VERSION" ] && [ "$FORCE" = 0 ]; then
  if [ "$(cat "$OUT_DIR/VERSION")" = "$KERNEL_TAG" ] && all_present && verify_all; then
    echo "vendored headers already at $KERNEL_TAG — nothing to do (use --force to re-fetch)"
    exit 0
  fi
  echo "vendored state differs from $KERNEL_TAG — re-fetching"
fi

mkdir -p "$OUT_DIR"
: > "$OUT_DIR/SHA256SUMS"
for h in "${HEADERS[@]}"; do
  dest="$OUT_DIR/$h"
  mkdir -p "$(dirname "$dest")"
  if [ -f "$dest" ] && [ "$FORCE" = 0 ]; then
    echo "exists:  $h"
  else
    fetch_file "$h" "$dest"
  fi
  shasum -a 256 "$dest" >> "$OUT_DIR/SHA256SUMS"
done

printf '%s\n' "$KERNEL_TAG" > "$OUT_DIR/VERSION"
echo "done: ${#HEADERS[@]} headers vendored at $KERNEL_TAG -> $OUT_DIR"
