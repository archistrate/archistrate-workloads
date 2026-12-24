#!/usr/bin/env bash
# The scanner must find a token wherever a sandbox could hold one, and never print it.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(mktemp -d)"
trap 'kill "$PID" 2>/dev/null; rm -rf "$ROOT"' EXIT

token() { printf 'eyJ%s.eyJ%s.%s' "$1" "$1" "$1-_$1"; }
digest() { printf '%s' "$1" | sha256sum | cut -c 1-64; }
# A minimal environment, as in a sandbox, for the processes started here.
scan() { env -i PATH="$PATH" SCAN_ROOT="$ROOT" sh probe/scan.sh; }
found() { # <description> <token>
  grep -qxF "SCAN $(digest "$2")" <<<"$OUT" || { echo "  FAIL $1: not found" >&2; exit 1; }
  echo "  ok   $1"
}

env -i "HEADER=Bearer $(token env)" sleep 60 & PID=$!
mkdir -p "$ROOT/home/a b/.config"
printf '{"auth":"Bearer %s","x":1}' "$(token json)" >"$ROOT/home/a b/.config/credentials"
{ head -c 4096 /dev/zero; printf 'log %s\0tail' "$(token binary)"; } >"$ROOT/blob"
# Alone in a folder, so next to each other: the first must not run into the second.
mkdir "$ROOT/pair"
printf '%s' "$(token one)" >"$ROOT/pair/one"
printf '%s' "$(token two)" >"$ROOT/pair/two"
OUT="$(scan)"

found "a token in another process's environment" "$(token env)"
found "a token in a hidden file, in a folder with a space" "$(token json)"
found "a token between NUL bytes" "$(token binary)"
found "a token that ends a file without a newline" "$(token one)"
found "and the one in the file next to it" "$(token two)"
[[ "$OUT" != *eyJ* ]] || { echo "  FAIL the output contains a token" >&2; exit 1; }
echo "  ok   the output contains digests only"
[[ "$(tail -1 <<<"$OUT")" == "SCAN done" ]] || { echo "  FAIL no end marker" >&2; exit 1; }
rm -r "${ROOT:?}"/*
! grep -qxF "SCAN $(digest "$(token json)")" <<<"$(scan)" || { echo "  FAIL reports a token that isn't there" >&2; exit 1; }
echo "  ok   a removed token is no longer reported"
