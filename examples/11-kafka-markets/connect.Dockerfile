# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# 11-kafka-markets connect image: Strimzi's Kafka image (Kafka Connect 4.3.0) plus
# ClickHouse's sink connector, for the KafkaConnect resource in manifests/connect.
#
# Not Strimzi's own build (spec.build): that needs registry push credentials in the
# cluster. Built per architecture by .github/workflows/images.yml, tagged
# inputs-<hash> and pinned by digest (docs/adr/0002-workload-images.md).
#
# Keep the base at the version of the platform's Strimzi operator and Kafka cluster
# (archistrate-platform infrastructure/images/strimzi-kafka/images.yaml): the
# operator starts the scripts that are in this image.
# Upgrading the connector: change the version and the checksum (GitHub shows it on
# the release), then review connect/java-libraries.tsv; the build stops if the jar
# bundles something new.
# ---------------------------------------------------------------------------
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS plugin
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl unzip \
 && rm -rf /var/lib/apt/lists/*
ARG CONNECTOR=clickhouse-kafka-connect-v1.7.0
ARG CONNECTOR_SHA256=3bbca83137793ff1f75485c4fc0a48ba74e4d5a0826e3e5304eb50bd20b573ab
RUN set -eu; \
    curl -fsSLo /tmp/plugin.zip "https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/${CONNECTOR##*-}/$CONNECTOR.zip"; \
    echo "$CONNECTOR_SHA256  /tmp/plugin.zip" | sha256sum -c -; \
    unzip -q /tmp/plugin.zip -d /tmp; \
    mkdir /out; \
    mv "/tmp/$CONNECTOR" /out/plugin
COPY examples/11-kafka-markets/connect /src
RUN /src/third-party-notices.sh /out/plugin /src/java-libraries.tsv /src/licenses /out/doc

FROM quay.io/strimzi/kafka:1.1.0-kafka-4.3.0@sha256:b6848a53c01eec98b37866450a1227c3a41707785ec65b37063d2733a105bf36
COPY --from=plugin /out/plugin/ /opt/kafka/plugins/clickhouse-kafka-connect/
COPY --from=plugin /out/doc/ /usr/share/doc/ex11-connect/
USER 1001
