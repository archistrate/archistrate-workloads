#!/usr/bin/env bash
# Tear down example 11-kafka-markets and prove nothing is left. Idempotent.
# Order (DESIGN §10): the BFF's Kafka identity is deleted last but one, because
# it is needed to clean up and to prove the cleanup.
#   1. SparkApplications the console created (K.5a), and their pods
#   2. the Application (cascade): market-sim stops, and Kafka Connect leaves its groups (K.7b).
#      Then the ClickHouse tables and views (K.7a), which ends the Kafka engine's
#      consumption; the database and its users are the platform's
#   3. as the BFF: delete consumer groups ex11.* (and ClickHouse's) and topics ex11.scratch.*
#   4. delete the KafkaTopics, then list until ex11.* is empty
#   5. the Polaris objects (tables, namespace, roles, principals, realm roles) and
#      the tables' files, then the RustFS bucket and policies
#   6. KafkaUsers, Keycloak clients, the console's throwaway users, secrets,
#      Argo CD's Role and the console's Role in `kafka`
#   7. leftover check (labelled objects + Keycloak clients and users, RustFS,
#      Kafka topics, Polaris)
# Known residue: transactional ids expire after transactional.id.expiration.ms (7 days).
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_require yq od
ex_kc_login

if kubectl get crd sparkapplications.spark.apache.org >/dev/null 2>&1; then
  ex_log "Deleting SparkApplications ($EX_SELECTOR)"
  kubectl -n "$EX_NAMESPACE" delete sparkapplications.spark.apache.org -l "$EX_SELECTOR" \
    --ignore-not-found --wait=true --timeout="${EX_TIMEOUT}s" >/dev/null
  # The operator deletes the driver; the driver's owner reference takes the executors.
  kubectl -n "$EX_NAMESPACE" wait --for=delete pod -l ex11.lab/spark=true --timeout="${EX_TIMEOUT}s" >/dev/null 2>&1 \
    || ex_warn "Spark pods are still terminating (the leftover check lists them)."
  ex_ok "no SparkApplication left"
fi

ex_app_delete
# A connector that experiment A3 left behind isn't part of the Application.
if kubectl get crd kafkaconnectors.kafka.strimzi.io >/dev/null 2>&1; then
  kubectl -n "$EX_NAMESPACE" delete kafkaconnectors.kafka.strimzi.io -l "$EX_SELECTOR" --ignore-not-found >/dev/null
fi

CLICKHOUSE_LEFTOVERS=""
if clickhouse_granted; then
  ex_log "Dropping the ClickHouse tables and views of database ex11_markets"
  # A stopped ClickHouse must not block the rest: what stays is reported at the end.
  if ch_credentials_apply && ch_schema drop >&2; then
    ex_ok "the ClickHouse database ex11_markets is empty"
  else
    CLICKHOUSE_LEFTOVERS="clickhouse tables in ex11_markets (not dropped: job log above)"
    ex_warn "the ClickHouse tables were not dropped."
  fi
fi

KAFKA_LEFTOVERS="" KAFKA_ENGINE_LEFTOVER=""
bff_usable() {
  services_image >/dev/null \
    && kubectl -n "$EX_NAMESPACE" get secret "$(ns_secret console-bff)" >/dev/null 2>&1 \
    && kubectl -n "$EX_KAFKA_NAMESPACE" get kafkauser "$(client_id console-bff)" >/dev/null 2>&1
}
if bff_usable; then
  ex_kafka_ca_secret "$JOB_CA_SECRET"
  ex_log "Deleting consumer groups ex11.* and topics ex11.scratch.* (as $(client_id console-bff))"
  lab console-bff cleanup --groups ex11. --topics ex11.scratch. >&2 || ex_die "Kafka cleanup failed (job log above)."
  if clickhouse_granted; then
    # A server leaves the group within 45 s after its table is gone: the cleanup retries that long.
    lab console-bff cleanup --groups "$CH_GROUP" --topics ex11.scratch. >&2 \
      || KAFKA_ENGINE_LEFTOVER="kafka group $CH_GROUP"
  fi
  ex_log "Deleting the KafkaTopics"
  kubectl delete -f "$KAFKA_TOPICS_FILE" --ignore-not-found --wait=true --timeout="${EX_TIMEOUT}s" >/dev/null
  deadline=$((SECONDS + EX_TIMEOUT))
  while :; do
    listing="$(lab console-bff list --prefix ex11.)" || ex_die "listing ex11.* failed: $listing"
    KAFKA_LEFTOVERS="$(sed -n 's/^ *\(topic\|group\) /kafka \1 /p' <<<"$listing")"
    [[ -z "$KAFKA_LEFTOVERS" ]] && { ex_ok "Kafka lists no ex11.* topics or groups"; break; }
    (( SECONDS < deadline )) || break
    sleep 5
  done
else
  ex_warn "the console BFF's Kafka identity is gone: deleting the KafkaTopics without the Kafka-side check."
  kubectl delete -f "$KAFKA_TOPICS_FILE" --ignore-not-found --wait=true --timeout="${EX_TIMEOUT}s" >/dev/null
fi

ex_log "Deleting the Polaris objects of lakehouse.$ICEBERG_NAMESPACE and the tables' files"
ex_polaris_delete "$ICEBERG_NAMESPACE" "${POLARIS_GRANTS[@]}"

ex_log "Deleting the RustFS bucket $BUCKET and its policies"
ex_rustfs_delete "$BUCKET" "${RUSTFS_SAS[@]}"

ex_prereq_delete
kubectl delete -f "$CONNECT_CREDENTIALS_FILE" -f "$CH_CREDENTIALS_FILE" --ignore-not-found --wait=true --timeout="${EX_TIMEOUT}s" >/dev/null
for role in "${CONSOLE_USERS[@]}"; do
  ex_kc_user_delete "$(console_user "$role")"
done
for ns in "$EX_NAMESPACE" "$EX_KC_NAMESPACE"; do
  kubectl -n "$ns" delete secret -l "$EX_SELECTOR" --ignore-not-found >/dev/null
done
ex_ok "client secrets deleted"

# Out-of-cluster state: Keycloak clients (the operator deletes them with the CR),
# the RustFS bucket and policies, Kafka topics and groups seen in step 4, the
# Polaris objects, realm roles and table files, and any pod in the namespace (the
# platform owns the namespace and its spark SA).
ex_extra_leftovers() {
  local client role
  for client in "${COMPONENTS[@]/#/$EX_APP-}" "$CONSOLE_CLIENT"; do
    [[ -z "$(ex_kcadm get clients -r "$EX_KC_REALM" -q clientId="$client" --fields clientId --format csv --noquotes)" ]] \
      || echo "keycloak client $client"
  done
  for role in "${CONSOLE_USERS[@]}"; do
    [[ -z "$(ex_kc_user_id "$(console_user "$role")")" ]] || echo "keycloak user $(console_user "$role")"
  done
  ex_kc_example_roles
  ex_rustfs_leftovers "$BUCKET" "${RUSTFS_SAS[@]}"
  ex_polaris_leftovers "$ICEBERG_NAMESPACE" "${POLARIS_GRANTS[@]}"
  [[ -z "$KAFKA_LEFTOVERS" ]] || printf '%s\n' "$KAFKA_LEFTOVERS"
  [[ -z "$KAFKA_ENGINE_LEFTOVER" ]] || printf '%s\n' "$KAFKA_ENGINE_LEFTOVER"
  [[ -z "$CLICKHOUSE_LEFTOVERS" ]] || printf '%s\n' "$CLICKHOUSE_LEFTOVERS"
  kubectl -n "$EX_NAMESPACE" get pods -o name | sed 's/^/kubernetes /'
}
ex_leftovers
