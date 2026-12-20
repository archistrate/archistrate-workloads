#!/usr/bin/env bash
# Verify example 11-kafka-markets (K.1). Positive: Argo CD owns a running
# market-sim; offsets advance on every partition of trades and quotes; each
# security_id sits on one partition, the one Java's partitioner picks
# (murmur2 mod 6); live records and the schema fixtures validate. Negative: the
# brokers refuse writes outside each identity's ACLs and a client without a
# valid token. Each Kafka check runs as an ex11-lab Job with the named identity.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_require yq
services_image >/dev/null || ex_die "the services image is not pinned."
[[ -n "$(kubectl -n "$EX_NAMESPACE" get secret "$(ns_secret lab)" -o name 2>/dev/null)" ]] \
  || ex_die "Secret $EX_NAMESPACE/$(ns_secret lab) not found: run $(dirname "$0")/deploy.sh first."
ex_kafka_ca_secret "$JOB_CA_SECRET"

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}
quiet_lab() { lab "$@" >&2; }
quiet_unauthenticated() { lab_unauthenticated "$@" >&2; }

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
tracked() { # <group> <kind> <resource> <name>
  [[ "$(kubectl -n "$EX_NAMESPACE" get "$3" "$4" -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:$1/$2:$EX_NAMESPACE/$4" ]]
}
runtime_tracked() {
  tracked apps StatefulSet statefulsets market-sim \
    && tracked "" ServiceAccount serviceaccounts market-sim \
    && tracked external-secrets.io ExternalSecret externalsecrets kafka-cluster-ca \
    && tracked networking.k8s.io NetworkPolicy networkpolicies default-deny-ingress
}
market_sim_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get statefulset market-sim -o jsonpath='{.status.readyReplicas}')" == 1 ]]
}
ca_copied() {
  [[ -n "$(kubectl -n "$EX_NAMESPACE" get secret kafka-cluster-ca -o jsonpath='{.data.ca\.crt}' 2>/dev/null)" ]]
}
crs_ready() { # <kind> <count>
  local n
  n="$(kubectl -n "$EX_KAFKA_NAMESPACE" get "$1" -l "$EX_SELECTOR" -o json \
    | jq '[.items[] | select(.status.conditions[]? | .type == "Ready" and .status == "True")] | length')"
  printf '    %s Ready: %s of %s\n' "$1" "$n" "$2" >&2
  [[ "$n" == "$2" ]]
}
rustfs_present() {
  local out
  out="$(ex_rustfs_leftovers "$BUCKET" "${RUSTFS_SAS[@]}")"
  printf '    %s\n' "${out//$'\n'/$'\n'    }" >&2
  [[ "$(grep -c '^rustfs ' <<<"$out")" == $((1 + ${#RUSTFS_SAS[@]})) ]]
}

T=ex11.markets.trades.v1
Q=ex11.markets.quotes.v1
ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "StatefulSet, ServiceAccount, ExternalSecret and NetworkPolicy are tracked by $EX_APP" runtime_tracked
check "market-sim-0 is ready" market_sim_ready
check "the Strimzi cluster CA was copied into $EX_NAMESPACE by ESO" ca_copied
check "10 KafkaTopics are Ready" crs_ready kafkatopics 10
check "4 KafkaUsers are Ready" crs_ready kafkausers 4
check "RustFS bucket $BUCKET and the ${#RUSTFS_SAS[@]} ServiceAccount policies exist" rustfs_present
check "the schema fixtures pass and fail as labelled" quiet_lab lab schemas
check "offsets advance on every partition of $T and $Q (as $(client_id lab))" \
  quiet_lab lab offsets --topic "$T" --topic "$Q" --within 420
check "each security_id sits on one partition, = murmur2(key) mod 6 (Java's partitioner)" \
  quiet_lab lab partitioning --topic "$T" --topic "$Q" --sample 500
check "live trades match trade.v1" quiet_lab lab validate --topic "$T" --schema trade.v1
check "live quotes match quote.v1" quiet_lab lab validate --topic "$Q" --schema quote.v1
check "instruments match instrument.v1" quiet_lab lab validate --topic ex11.markets.instruments.v1 --schema instrument.v1
check "state records match state.v1" quiet_lab lab validate --topic ex11.lab.state.v1 --schema state.v1
check "timeline events match lab-event.v1" quiet_lab lab validate --topic ex11.lab.events.v1 --schema lab-event.v1

ex_log "Negative checks (the brokers enforce each identity's ACLs and require a valid token)"
check "market-sim writing to ex11.markets.bars.1m.v1 is refused (TOPIC_AUTHORIZATION_FAILED)" \
  quiet_lab market-sim produce --topic ex11.markets.bars.1m.v1 --expect denied
check "market-sim writing to the platform's app-events is refused (TOPIC_AUTHORIZATION_FAILED)" \
  quiet_lab market-sim produce --topic app-events --expect denied
check "the read-only auditor writing to $T is refused (TOPIC_AUTHORIZATION_FAILED)" \
  quiet_lab auditor produce --topic "$T" --expect denied
check "a client without a valid token is refused (SASL authentication failure)" \
  quiet_unauthenticated connect --expect auth-failed

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
