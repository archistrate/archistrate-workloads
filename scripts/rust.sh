#!/usr/bin/env bash
# Check every Rust workspace of the repo: fmt, clippy, tests, and the license and
# source allow-list (deny.toml) when cargo-deny is installed. The root workspace
# holds the shared crates; an example or unit with its own image may have its own
# (docs/adr/0002-workload-images.md, decision 10). CI runs the same script.
set -euo pipefail
cd "$(dirname "$0")/.."
# One target directory for all of them, so CI caches one path.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"

mapfile -t manifests < <(git ls-files --cached --others --exclude-standard '*Cargo.toml' | xargs -r grep -l '^\[workspace\]')
(( ${#manifests[@]} )) || { echo "No Cargo workspace."; exit 0; }
command -v cargo-deny >/dev/null || echo "Warning: cargo-deny is not installed; skipping the license check." >&2

for manifest in "${manifests[@]}"; do
  echo "==> $manifest"
  cargo fmt --manifest-path "$manifest" --all --check
  cargo clippy --manifest-path "$manifest" --workspace --all-targets --locked -- -D warnings
  cargo test --manifest-path "$manifest" --workspace --locked
  if command -v cargo-deny >/dev/null; then
    cargo deny --manifest-path "$manifest" --config "$PWD/deny.toml" --locked check licenses sources
  fi
done
