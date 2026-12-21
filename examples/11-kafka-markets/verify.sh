#!/usr/bin/env bash
# Verify example 11-kafka-markets (K.1). Positive: Argo CD owns a running
# market-sim; offsets advance on every partition of trades and quotes; each
# security_id sits on one partition, the one Java's partitioner picks
# (murmur2 mod 6); live records and the schema fixtures validate. Negative: the
# brokers refuse writes outside each identity's ACLs and a client without a
# valid token. Each Kafka check runs as an ex11-lab Job with the named identity.
# K.2 (the console): a kafka-viewers user signs in through oauth2-proxy and walks
# cluster -> topic -> partition through the BFF API; `nobody` (no Kafka role) is
# refused by oauth2-proxy (403); the BFF itself refuses a missing token and a
# token issued to another client (401), reached through a port-forward.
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
    && tracked apps Deployment deployments kafka-console \
    && tracked apps Deployment deployments kafka-console-oauth2-proxy \
    && tracked gateway.networking.k8s.io HTTPRoute httproutes kafka-lab \
    && tracked "" ServiceAccount serviceaccounts market-sim \
    && tracked external-secrets.io ExternalSecret externalsecrets kafka-cluster-ca \
    && tracked networking.k8s.io NetworkPolicy networkpolicies default-deny-ingress
}
console_ready() {
  local d
  for d in kafka-console kafka-console-oauth2-proxy; do
    [[ "$(kubectl -n "$EX_NAMESPACE" get deployment "$d" -o jsonpath='{.status.readyReplicas}')" == 1 ]] || return 1
  done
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
check "StatefulSet, Deployments, HTTPRoute, ServiceAccount, ExternalSecret and NetworkPolicy are tracked by $EX_APP" runtime_tracked
check "market-sim-0 is ready" market_sim_ready
check "kafka-console and its oauth2-proxy are ready" console_ready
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

ex_log "Console (K.2): $EX11_CONSOLE_URL through oauth2-proxy, as the throwaway users"
JAR_DIR="$(mktemp -d)"
PF_PID=""
cleanup() { [[ -n "$PF_PID" ]] && kill "$PF_PID" 2>/dev/null; rm -rf "$JAR_DIR"; }
trap cleanup EXIT
api() { # <role> <path> [jq filter]: GET through oauth2-proxy as that user; the JSON (or filtered) on stdout
  local status
  status="$(ex_oidc_get "$EX11_CONSOLE_URL/api$2" "$JAR_DIR/$1" "$JAR_DIR/body")"
  [[ "$status" == 200 ]] || { printf '    GET /api%s as %s: HTTP %s %s\n' "$2" "$1" "$status" "$(head -c 300 "$JAR_DIR/body")" >&2; return 1; }
  jq -er "${3:-.}" "$JAR_DIR/body"
}
signs_in() { # <role> <expected status>
  local got
  got="$(ex_oidc_browser "$EX11_CONSOLE_URL" "$(console_user "$1")" "$(console_password "$1")" "$JAR_DIR/$1")"
  printf '    %s: HTTP %s\n' "$(console_user "$1")" "$got" >&2
  [[ "$got" == "$2" ]]
}
spa_served() {
  [[ "$(ex_oidc_get "$EX11_CONSOLE_URL/" "$JAR_DIR/viewer" "$JAR_DIR/body")" == 200 ]] \
    && grep -q '<div id="root">' "$JAR_DIR/body"
}
me_is() { # <role> <jq predicate on /api/me>
  api "$1" /me "$2" >/dev/null
}
cluster_view() {
  local c
  c="$(api viewer /cluster)" || return 1
  printf '    cluster %s: brokers %s, controller %s, quorum nodes %s, Kafka %s\n' \
    "$(jq -r .cluster_id <<<"$c")" "$(jq -c '[.brokers[].id]' <<<"$c")" "$(jq -r .controller_id <<<"$c")" \
    "$(jq '.quorum | length' <<<"$c")" "$(jq -r .kafka.version <<<"$c")" >&2
  jq -e '(.brokers | length) == 3 and .controller_id != null and .cluster_id != null and .kafka.version != null' <<<"$c" >/dev/null
}
quorum_view() {
  api viewer /cluster '(.quorum | length) == 3 and ([.quorum[] | select(.state == "leader")] | length) == 1
    and .active_controller == ([.quorum[] | select(.state == "leader")][0].node)' >/dev/null
}
topics_view() {
  local t
  t="$(api viewer /topics)" || return 1
  printf '    %s topics; %s: %s\n' "$(jq length <<<"$t")" "$T" \
    "$(jq -c --arg t "$T" '.[] | select(.name == $t) | {partitions, replication_factor, gitops: (.gitops != null), records, size_bytes}' <<<"$t")" >&2
  jq -e --arg t "$T" '(map(.name) | all(startswith("ex11."))) and
    (.[] | select(.name == $t) | .partitions == 6 and .replication_factor == 3 and .gitops != null and .records > 0)' <<<"$t" >/dev/null
}
topic_view() {
  api viewer "/topics/$T" '(.partitions | length) == 6 and all(.partitions[]; .leader >= 0 and .log_end_offset > 0 and (.isr | length) == 3)
    and (.kafka_topic.metadata.name == "'"$T"'") and (.configs | any(.name == "min.insync.replicas" and .value == "2"))' >/dev/null
}
topic_metrics() {
  api viewer "/topics/$T" 'all(.partitions[]; .size_bytes != null and .size_bytes > 0 and .records_per_sec != null)' >/dev/null
}
partition_view() {
  api viewer "/topics/$T/partitions/0" '(.replicas | length) == 3 and ([.replicas[] | select(.leader)] | length) == 1
    and all(.replicas[]; .in_sync and .size_bytes != null)' >/dev/null
}
admin_signs_in() { signs_in admin 200 && me_is admin '.admin'; }
bff_port_forward() {
  local port
  port="$(( 20000 + RANDOM % 20000 ))"
  kubectl -n "$EX_NAMESPACE" port-forward svc/kafka-console "$port:8080" >"$JAR_DIR/pf.log" 2>&1 & PF_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null "http://127.0.0.1:$port/healthz" && { BFF="http://127.0.0.1:$port"; return 0; }
    sleep 0.5
  done
  cat "$JAR_DIR/pf.log" >&2; return 1
}
bff_status() { # <expected> [curl args...]
  local want="$1" got; shift
  got="$(curl -s -o /dev/null -w '%{http_code}' "$@" "$BFF/api/topics")"
  printf '    HTTP %s\n' "$got" >&2
  [[ "$got" == "$want" ]]
}
bff_refuses_foreign_token() {
  local token
  token="$(ex_oidc_client_token "$(client_id console-bff)" \
    "$(kubectl -n "$EX_NAMESPACE" get secret "$(ns_secret console-bff)" -o jsonpath='{.data.client-secret}' | base64 -d)")"
  [[ -n "$token" ]] || { echo "    no client-credentials token" >&2; return 1; }
  bff_status 401 -H "X-Forwarded-Access-Token: $token"
}

check "the viewer ($(console_user viewer)) signs in through oauth2-proxy" signs_in viewer 200
check "the console's SPA is served to the viewer" spa_served
check "the BFF sees the viewer as kafka-viewer, not admin" me_is viewer '.viewer and (.admin | not) and (.roles == ["kafka-viewer"])'
check "viewer: cluster (id, 3 brokers, controller, Kafka version)" cluster_view
check "viewer: KRaft quorum of 3 nodes, one leader = the active controller (Prometheus, platform P8)" quorum_view
check "viewer: topics are ex11.* only; $T has 6 partitions, RF 3, a GitOps owner and records" topics_view
check "viewer: $T partitions (leaders, ISR 3, log end > 0), its KafkaTopic and min.insync.replicas=2" topic_view
check "viewer: $T partition sizes and rates from Prometheus" topic_metrics
check "viewer: partition $T/0 has 3 in-sync replicas and one leader" partition_view
check "the admin ($(console_user admin)) signs in and is kafka-admin" admin_signs_in

ex_log "Console negative checks"
check "nobody ($(console_user nobody), no Kafka role) is refused by oauth2-proxy (403)" signs_in nobody 403
if bff_port_forward; then
  check "the BFF refuses a request without a token (401)" bff_status 401
  check "the BFF refuses a malformed token (401)" bff_status 401 -H "X-Forwarded-Access-Token: not.a.token"
  check "the BFF refuses a token issued to another client, $(client_id console-bff) (401)" bff_refuses_foreign_token
else
  printf '  FAIL %s\n' "port-forward to svc/kafka-console" >&2; failures=$((failures + 1))
fi

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
