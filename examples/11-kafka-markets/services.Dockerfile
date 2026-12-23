# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# 11-kafka-markets services image: market-sim, ex11-lab, lake-sink,
# market-auditor, lab-consumer and ch-sink. Rust, librdkafka, OpenSSL,
# curl, zstd and AWS-LC (lake-sink's TLS to S3) all linked statically; glibc
# from the distroless base.
#
# Built natively per architecture by .github/workflows/images.yml (no QEMU),
# tagged inputs-<hash> and pinned by digest (docs/adr/0002-workload-images.md).
# Build context: the repository root. Every COPY source must be an input in
# images.yaml (scripts/images/check.sh enforces it).
#
# Build cache (ADR 0002, decision 9): cargo-chef compiles the dependencies
# (librdkafka, OpenSSL, curl, zstd: most of the build time) in their own layer,
# keyed only by the dependency graph, so source changes reuse it.
# ---------------------------------------------------------------------------
FROM rust:1.97.1-slim-bookworm@sha256:2775a09d208ff0d7c1f50490c45b62db929e87ba1dcbc3f2132ac71a704bcdd3 AS chef
ARG TARGETARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake make g++ perl pkg-config jq curl xz-utils ca-certificates \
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
COPY Cargo.toml Cargo.lock ./
COPY examples/11-kafka-markets/crates examples/11-kafka-markets/crates
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json -p market-sim -p ex11-lab -p lake-sink -p market-auditor -p lab-consumer -p ch-sink
COPY Cargo.toml Cargo.lock ./
COPY examples/11-kafka-markets/crates examples/11-kafka-markets/crates
COPY examples/11-kafka-markets/schemas examples/11-kafka-markets/schemas
RUN cargo build --release --locked -p market-sim -p ex11-lab -p lake-sink -p market-auditor -p lab-consumer -p ch-sink \
 && mkdir -p /out/bin \
 && cp target/release/market-sim target/release/ex11-lab target/release/lake-sink target/release/market-auditor target/release/lab-consumer target/release/ch-sink /out/bin/
COPY examples/11-kafka-markets/scripts/third-party-notices.sh /usr/local/bin/
RUN third-party-notices.sh /out/doc

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /out/bin/ /usr/local/bin/
COPY --from=build /out/doc/ /usr/share/doc/ex11-services/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/market-sim"]
