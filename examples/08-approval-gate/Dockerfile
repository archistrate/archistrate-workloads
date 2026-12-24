# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# 08-approval-gate: approval-gate, a static-dependency Rust binary (no C libraries)
# on a distroless base.
#
# Built natively per architecture by .github/workflows/images.yml (no QEMU),
# tagged inputs-<hash> and pinned by digest (docs/adr/0002-workload-images.md).
# Build context: the repository root. Every COPY source must be an input in
# images.yaml (scripts/images/check.sh enforces it). cargo-chef compiles the
# dependencies in their own cached layer (ADR 0002, decision 9).
# ---------------------------------------------------------------------------
FROM rust:1.97.1-slim-bookworm@sha256:2775a09d208ff0d7c1f50490c45b62db929e87ba1dcbc3f2132ac71a704bcdd3 AS chef
ARG TARGETARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends jq curl xz-utils ca-certificates \
 && rm -rf /var/lib/apt/lists/*
# cargo-chef 0.1.78, the release binary pinned by checksum.
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) arch=x86_64;  sum=aca691abfbfbbe00d482e0ed2249eec3091b65e96a0ce92947fb5b254d48b16d ;; \
      arm64) arch=aarch64; sum=cd59b90fce5fa84c4189648fec33404ec5491791eebdb812df5e7fca8336408d ;; \
      *) echo "unsupported TARGETARCH '$TARGETARCH'" >&2; exit 1 ;; \
    esac; \
    name="cargo-chef-$arch-unknown-linux-musl"; \
    curl -fsSLo /tmp/chef.tar.xz "https://github.com/LukeMathWalker/cargo-chef/releases/download/v0.1.78/$name.tar.xz"; \
    echo "$sum  /tmp/chef.tar.xz" | sha256sum -c -; \
    tar -xJf /tmp/chef.tar.xz -C /tmp; \
    mv "/tmp/$name/cargo-chef" /usr/local/cargo/bin/; \
    rm -rf /tmp/chef.tar.xz "/tmp/$name"
WORKDIR /src

FROM chef AS planner
COPY examples/08-approval-gate/gate ./
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json
COPY examples/08-approval-gate/gate ./
# The third-party notices: every linked crate with its license (ADR 0002, decision 8).
RUN cargo build --release --locked \
 && mkdir -p /out/doc \
 && cp target/release/approval-gate /out/ \
 && cargo metadata --format-version 1 --locked --filter-platform "$(rustc -vV | sed -n 's/^host: //p')" \
      | jq -r '.packages[] | select(.source != null) | [.name, .version, (.license // "see crate"), (.repository // "")] | @tsv' \
      | sort -u >/out/doc/RUST-CRATES.tsv

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /out/approval-gate /usr/local/bin/approval-gate
COPY --from=build /out/doc/ /usr/share/doc/approval-gate/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/approval-gate"]
