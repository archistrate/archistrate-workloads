# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# 11-kafka-markets services image: market-sim and ex11-lab (later also
# lake-sink, market-auditor, lab-consumer, ch-sink). Rust, librdkafka, OpenSSL,
# curl and zstd all linked statically; glibc from the distroless base.
#
# Built natively per architecture by .github/workflows/images.yml (no QEMU),
# tagged inputs-<hash> and pinned by digest (docs/adr/0002-workload-images.md).
# Build context: the repository root. Every COPY source must be an input in
# images.yaml (scripts/images/check.sh enforces it).
# ---------------------------------------------------------------------------
FROM rust:1.97.1-slim-bookworm@sha256:2775a09d208ff0d7c1f50490c45b62db929e87ba1dcbc3f2132ac71a704bcdd3 AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake make g++ perl pkg-config jq \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY examples/11-kafka-markets/crates examples/11-kafka-markets/crates
COPY examples/11-kafka-markets/schemas examples/11-kafka-markets/schemas
RUN cargo build --release --locked -p market-sim -p ex11-lab \
 && mkdir -p /out/bin \
 && cp target/release/market-sim target/release/ex11-lab /out/bin/
COPY examples/11-kafka-markets/scripts/third-party-notices.sh /usr/local/bin/
RUN third-party-notices.sh /out/doc

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /out/bin/ /usr/local/bin/
COPY --from=build /out/doc/ /usr/share/doc/ex11-services/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/market-sim"]
