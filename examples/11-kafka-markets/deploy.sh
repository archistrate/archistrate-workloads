#!/usr/bin/env bash
# Deploy example 11-kafka-markets (K.1: the generator, topics, identities and
# harness; K.2: the Kafka console behind oauth2-proxy, its login client and
# three throwaway users: viewer, admin, nobody; K.5a: the Spark identity and the
# Iceberg namespace lakehouse.ex11_markets in Polaris; the console starts the
# Spark bars stream itself, from the Lab; K.7a: the ClickHouse tables and ch-sink,
# if the platform has granted the example its database there; EX11_CLICKHOUSE=0
# leaves them out and =1 insists on them; K.7b: Kafka Connect as well, if the platform
# grants that too; EX11_CONNECT=0 or 1). Idempotent. Overrides, written as the first control record:
#   EX11_UNIVERSE (22-1000, ★100)  EX11_SPEED (1-60, ★10)  EX11_RATE (1-2000, ★200)  EX11_SEED (★42)
# Re-running resets market-sim's spec to the Git defaults plus these overrides.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_require yq od
[[ "$(kubectl get namespace "$EX_NAMESPACE" -o jsonpath='{.metadata.labels.platform\.archistrate\.dev/app-namespace}' 2>/dev/null)" == true ]] \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned application namespace (archistrate-platform ADR 0010): the Kafka tier creates it."
image="$(services_image)" || ex_die "the services image is not pinned: run scripts/images/pin.sh examples/$EX_NAME."
ex_ok "image $image"
console="$(console_image)" || ex_die "the console image is not pinned: run scripts/images/pin.sh examples/$EX_NAME."
ex_ok "image $console"
ex_repo_credential

ex_log "Kafka identities (Keycloak clients + secrets)"
ex_kc_login
client_secrets_ensure
console_secrets_ensure
ex_prereq_apply
ex_kafka_wait_ready kafkatopics
ex_kafka_wait_ready kafkausers
kc_clients_wait

ex_log "Throwaway console users (passwords in Secret $EX_NAMESPACE/$CONSOLE_USERS_SECRET)"
console_users_ensure

ex_log "Polaris: Iceberg namespace lakehouse.$ICEBERG_NAMESPACE, its roles and principals"
ex_polaris_apply "$ICEBERG_NAMESPACE" "${POLARIS_GRANTS[@]}"

ex_log "RustFS bucket $BUCKET and per-ServiceAccount policies"
ex_rustfs_apply "$BUCKET" "${RUSTFS_GRANTS[@]}"

ex_log "market-sim spec (first control record, as $(client_id console-bff))"
ex_kafka_ca_secret "$JOB_CA_SECRET"
spec="$(control_spec)"
lab console-bff control --component market-sim --spec "$spec" --by "deploy.sh" >&2 \
  || ex_die "writing the control record failed (job log above)."

if clickhouse_wanted; then
  ex_log "ClickHouse: credentials (ESO), then the tables and views of database ex11_markets"
  ch_credentials_apply || ex_die "the ClickHouse credentials were not copied into $EX_NAMESPACE."
  EX_APP_COMPONENTS+=(clickhouse)
  tables=apply
  if connect_wanted; then
    connect_credentials_apply || ex_die "the connector's ClickHouse credentials were not copied into $EX_NAMESPACE."
    EX_APP_COMPONENTS+=(connect)
    tables=apply-connect
    ex_ok "with Kafka Connect (KafkaConnect $CONNECT_CLUSTER, connector $CONNECTOR)"
  else
    ex_ok "without Kafka Connect (EX11_CONNECT=$EX11_CONNECT)"
  fi
  ch_schema_apply "$tables" || ex_die "creating the ClickHouse tables failed (job log above). EX11_CLICKHOUSE=0 deploys without them."
else
  ex_ok "without ClickHouse (EX11_CLICKHOUSE=$EX11_CLICKHOUSE): no ch-sink, no Kafka Connect and no ClickHouse page"
fi

ex_app_apply
ex_app_wait 600
ex_log "Deployed $EX_NAME (spec $spec). Console: $EX11_CONSOLE_URL (users $(console_user viewer), $(console_user admin)). Next: $(dirname "$0")/verify.sh"
