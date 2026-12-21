# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# 11-kafka-markets console image: the Rust BFF (crates/kafka-console) serving
# the built React SPA (console/). One process, one port; oauth2-proxy runs in
# front of it (DESIGN §4.2).
#
# Built natively per architecture by .github/workflows/images.yml, tagged
# inputs-<hash> and pinned by digest (docs/adr/0002-workload-images.md). Build
# context: the repository root; every COPY source is an input in images.yaml.
# Build cache (ADR 0002, decision 9): npm ci and the cargo-chef dependency layer
# are keyed only by the lock files.
# ---------------------------------------------------------------------------
FROM node:24-bookworm-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS ui
WORKDIR /ui
COPY examples/11-kafka-markets/console/package.json examples/11-kafka-markets/console/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY examples/11-kafka-markets/console/index.html examples/11-kafka-markets/console/tsconfig.json examples/11-kafka-markets/console/vite.config.ts ./
COPY examples/11-kafka-markets/console/scripts scripts
COPY examples/11-kafka-markets/console/src src
RUN npm run build \
 && node scripts/licenses.mjs --notices /out/doc

FROM rust:1.97.1-slim-bookworm@sha256:2775a09d208ff0d7c1f50490c45b62db929e87ba1dcbc3f2132ac71a704bcdd3 AS chef
ARG TARGETARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake make g++ perl pkg-config jq curl xz-utils ca-certificates \
 && rm -rf /var/lib/apt/lists/*
# cargo-chef 0.1.78, the release binary pinned by checksum (as in services.Dockerfile).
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
RUN cargo chef cook --release --locked --recipe-path recipe.json -p kafka-console
COPY Cargo.toml Cargo.lock ./
COPY examples/11-kafka-markets/crates examples/11-kafka-markets/crates
COPY examples/11-kafka-markets/schemas examples/11-kafka-markets/schemas
RUN cargo build --release --locked -p kafka-console \
 && mkdir -p /out/bin \
 && cp target/release/kafka-console /out/bin/
COPY examples/11-kafka-markets/scripts/third-party-notices.sh /usr/local/bin/
RUN third-party-notices.sh /out/doc

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /out/bin/ /usr/local/bin/
COPY --from=build /out/doc/ /usr/share/doc/ex11-kafka-console/
COPY --from=ui /ui/dist/ /usr/share/kafka-console/ui/
COPY --from=ui /out/doc/ /usr/share/doc/ex11-kafka-console/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kafka-console"]
