#!/usr/bin/env bash
# Write the third-party notices of the statically linked Rust binaries into $1
# (docs/adr/0002-workload-images.md, decision 8): every crate with its license,
# plus the license texts of the vendored C libraries (librdkafka, OpenSSL, curl,
# zstd, zlib, AWS-LC). Runs in the image build, after `cargo build --release --locked`.
set -euo pipefail
out="${1:?usage: third-party-notices.sh <dir>}"
mkdir -p "$out"
host="$(rustc -vV | sed -n 's/^host: //p')"
cargo metadata --format-version 1 --locked --filter-platform "$host" \
  | jq -r '.packages[] | select(.source != null) | [.name, .version, (.license // "see crate"), (.repository // "")] | @tsv' \
  | sort -u >"$out/RUST-CRATES.tsv"
registry="${CARGO_HOME:-$HOME/.cargo}/registry/src"
copy() { # <glob> <name>
  local f
  for f in $1; do
    [[ -f "$f" ]] || continue
    cp "$f" "$out/$2"
    return 0
  done
  echo "Error: no license file matches $1" >&2
  exit 1
}
copy "$registry/*/rdkafka-sys-*/librdkafka/LICENSES.txt" LICENSE-librdkafka.txt
copy "$registry/*/openssl-src-*/openssl/LICENSE.txt" LICENSE-openssl.txt
copy "$registry/*/curl-sys-*/curl/COPYING" LICENSE-curl.txt
copy "$registry/*/zstd-sys-*/zstd/LICENSE" LICENSE-zstd.txt
copy "$registry/*/libz-sys-*/src/zlib/LICENSE" LICENSE-zlib.txt
copy "$registry/*/aws-lc-sys-*/aws-lc/LICENSE" LICENSE-aws-lc.txt
echo "$(wc -l <"$out/RUST-CRATES.tsv") crates; C libraries: $(cd "$out" && echo LICENSE-*)"
