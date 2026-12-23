#!/usr/bin/env bash
# Run it on a fresh deploy, before any experiment or Spark stream of your own: the
# Spark checks expect no table yet, and count every bar written twice.
#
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
# K.2b: the viewer reads messages (offset, timestamp, key, content filter), a live
# tail (SSE through oauth2-proxy and kgateway; a 4th one is refused) that moves no
# offsets, two running groups (classic and consumer protocol, ex11-lab Jobs) with
# lag per partition and Kafka Exporter history, a schema and the ACLs.
# K.3a: the admin creates, alters (the other overrides survive), grows, produces
# to and deletes a scratch topic, deletes records before an offset (the log start
# moves), and resets an empty group (refused while it has a member); the BFF
# refuses viewers, a missing CSRF header, GitOps topics, the scratch budget and
# the audit topic; every attempt of the run is in ex11.lab.audit.v1.
# K.3b (the Lab area): the viewer reads market-sim's spec next to its status; the
# admin stops and starts production, changes rate and speed live and the universe
# (pending until the next simulated day, after a typed confirmation), applies a
# preset and resets to the Git defaults (a tombstone); the settings survive a
# restart of market-sim and of the BFF; the BFF refuses viewers and specs outside
# control.v1.json; every Lab change is audited. The deploy's spec is restored.
# K.4a (lake-sink, market-auditor, the lake): both consumers report spec and
# status in the Lab and are scraped by Prometheus; with a batch per 20 s of record
# time (a typed confirmation) Parquet lands for every partition of trades, in
# RustFS (listed as root) and in the console (coverage without gaps or overlaps,
# a Parquet preview with DECIMAL prices); lake-sink killed mid-batch (kill -9)
# replays from its committed offsets with no gap, no overlapping object and
# nothing committed outside the lake, and the auditor stays clean; pausing the
# sink grows its group lag with the commits frozen, resuming drains it; the
# auditor pauses, resumes and rebuilds its view from the start of the simulated
# day; the BFF refuses viewers; every change is audited; both reset to Git defaults.
# K.4b (lab consumers, runs, timeline, brokers): the 8 lab consumers report
# stopped and in sync and are scraped; the BFF refuses viewers, unknown instances,
# foreign groups and missing run targets; experiments/G6.sh runs short (20,000
# events) as stop (about 0 duplicates) and as a static member's crash (no move,
# duplicates within one auto-commit interval), both without a gap; the viewer
# reads the group's timeline (with the Lab's actions marked), its evidence and the
# brokers panel; every lab-consumer and run change is audited.
# K.5a (the Spark bars stream): Polaris has the example's Iceberg namespace, roles
# and principals; the admin starts the stream from the Lab (a viewer can't); bars
# land in Iceberg (no duplicate (security, minute)) and on ex11.markets.bars.1m.v1
# (valid bar-1m.v1); the Lake page shows the table's snapshots with the streaming
# query id. A killed driver comes back and resumes from its S3 checkpoint with no
# duplicate rows (S3); a restart with its checkpoint adds none either; without it,
# `latest` leaves minutes without a bar and `earliest` duplicates bars (R2), in
# micro-batches bounded by maxOffsetsPerTrigger (B5). Stop needs the typed
# confirmation; every Spark action is audited. teardown.sh removes the tables,
# the namespace and the principals.
# K.5b (the spread, batch against stream): a new checkpoint replays the topics;
# every trade of the closed minutes has its spread row, with the latest quote at
# or before it. One Spark application at a time: a reconcile run is refused while
# the stream runs, and a start while a run does. For the replayed window without
# late events the batch job's bars equal the stream's; after 10% late events,
# batch - stream is exactly Spark's numRowsDroppedByWatermark, every bar
# explained (S1). The runs are audited; both specs go back to the Git defaults.
#
# K.7a (ClickHouse, if deployed with it): the example's tables exist and the
# read-only user can't create any; both replicas get the rows of both paths within
# seconds; each table has exactly the auditor's records, no duplicate and no hole,
# also after ch-sink was killed with open batches; a paused ch-sink keeps its
# partitions while the Kafka engine goes on. Without ClickHouse: no page, no panel.
#
# K.7b (Kafka Connect, if deployed with it): Strimzi runs the worker in this
# namespace; the connector's table is a third path in every check above, also after
# the worker was killed inside an INSERT. Without it: no third path, no connector.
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
    && tracked apps StatefulSet statefulsets lake-sink \
    && tracked apps StatefulSet statefulsets market-auditor \
    && tracked apps StatefulSet statefulsets lab-consumer \
    && tracked monitoring.coreos.com PodMonitor podmonitors ex11-lab \
    && tracked apps Deployment deployments kafka-console \
    && tracked apps Deployment deployments kafka-console-oauth2-proxy \
    && tracked gateway.networking.k8s.io HTTPRoute httproutes kafka-lab \
    && tracked "" ServiceAccount serviceaccounts market-sim \
    && tracked external-secrets.io ExternalSecret externalsecrets kafka-cluster-ca \
    && tracked networking.k8s.io NetworkPolicy networkpolicies default-deny-ingress \
    && tracked "" ConfigMap configmaps ex11-spark-jobs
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
consumers_ready() {
  local s
  for s in lake-sink market-auditor; do
    [[ "$(kubectl -n "$EX_NAMESPACE" get statefulset "$s" -o jsonpath='{.status.readyReplicas}')" == 1 ]] || return 1
  done
}
lab_consumers_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get statefulset lab-consumer -o jsonpath='{.status.readyReplicas}')" == 8 ]]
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
check "StatefulSets, Deployments, HTTPRoute, ServiceAccount, ExternalSecret, NetworkPolicy, PodMonitor and the Spark jobs ConfigMap are tracked by $EX_APP" runtime_tracked
check "market-sim-0 is ready" market_sim_ready
check "lake-sink-0 and market-auditor-0 are ready" consumers_ready
check "the 8 lab consumers (lab-consumer-0 … -7) are ready" lab_consumers_ready
check "kafka-console and its oauth2-proxy are ready" console_ready
check "the Strimzi cluster CA was copied into $EX_NAMESPACE by ESO" ca_copied
check "14 KafkaTopics are Ready" crs_ready kafkatopics 14
check "9 KafkaUsers are Ready" crs_ready kafkausers 9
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
# A connection to the remote kind host's gateway sometimes stalls in its connect phase:
# fail it after 10 s instead of 30 (api() retries reads).
: "${EX_OIDC_CURL:=--connect-timeout 10}"
JAR_DIR="$(mktemp -d)"
PF_PID=""
GROUP_PIDS=()
RESET_PID=""
cleanup() {
  [[ -n "$PF_PID" ]] && kill "$PF_PID" 2>/dev/null
  [[ -n "$RESET_PID" ]] && kill "$RESET_PID" 2>/dev/null
  local p; for p in "${GROUP_PIDS[@]}"; do kill "$p" 2>/dev/null; done
  rm -rf "$JAR_DIR"
}
trap cleanup EXIT
api() { # <role> <path> [jq filter]: GET through oauth2-proxy as that user; the JSON (or filtered) on stdout
  local status try
  # HTTP 000 is a connection that failed or timed out on the way to the remote kind host: a read is retried.
  for try in 1 2 3; do
    status="$(ex_oidc_get "$EX11_CONSOLE_URL/api$2" "$JAR_DIR/$1" "$JAR_DIR/body")"
    status="${status##*$'\n'}" # a failed curl prints 000 twice
    [[ "$status" == 000 ]] || break
    printf '    GET /api%s as %s: no connection (attempt %s of 3)\n' "$2" "$1" "$try" >&2
    sleep 5
  done
  [[ "$status" == 200 ]] || { printf '    GET /api%s as %s: HTTP %s %s\n' "$2" "$1" "$status" "$(head -c 300 "$JAR_DIR/body")" >&2; return 1; }
  jq -er "${3:-.}" "$JAR_DIR/body"
}
# The audit topic's end offset: where a section's audit records start. Not the workstation's
# clock: kind's Docker VM clock drifts (seen 5 s behind), so records stamped by the cluster
# right after a workstation timestamp fall before it.
audit_end() { api viewer "/topics/ex11.lab.audit.v1" '.partitions[0].log_end_offset'; }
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
# ---- K.2b: messages, live tail, consumer groups, schemas, ACLs
# The verification groups: one per protocol, read by ex11-lab Jobs as the lab identity.
G_CLASSIC=ex11.lab.verify.classic
G_CONSUMER=ex11.lab.verify.consumer
start_groups() { # background Jobs that hold both groups for 2 minutes
  local g proto
  for g in "$G_CLASSIC" "$G_CONSUMER"; do
    proto="${g##*.}"
    lab lab consume --group "$g" --topic "$T" --protocol "$proto" --seconds 120 --rate 20 >"$JAR_DIR/$proto.log" 2>&1 &
    GROUP_PIDS+=("$!")
  done
}
groups_finished() { # both readers ran their 2 minutes and left their groups (exit 0)
  local p rc=0
  for p in "${GROUP_PIDS[@]}"; do wait "$p" || rc=1; done
  GROUP_PIDS=()
  cat "$JAR_DIR/classic.log" "$JAR_DIR/consumer.log" >&2
  return "$rc"
}
api_status() { # <role> <path> <expected status>
  local got
  got="$(ex_oidc_get "$EX11_CONSOLE_URL/api$2" "$JAR_DIR/$1" "$JAR_DIR/status-body")"
  printf '    GET /api%s: HTTP %s %s\n' "$2" "$got" "$(head -c 200 "$JAR_DIR/status-body")" >&2
  [[ "$got" == "$3" ]]
}
messages_by_offset() {
  local end start m
  end="$(api viewer "/topics/$T/partitions/0" .partition.log_end_offset)" || return 1
  start=$(( end - 100 ))
  m="$(api viewer "/topics/$T/messages?partition=0&offset=$start&limit=20")" || return 1
  printf '    %s/0 from %s: %s records, offsets %s..%s\n' "$T" "$start" "$(jq '.records | length' <<<"$m")" \
    "$(jq '.records[0].offset' <<<"$m")" "$(jq '.records[-1].offset' <<<"$m")" >&2
  jq -r '.records[0].key.data' <<<"$m" >"$JAR_DIR/key"
  jq -e --argjson s "$start" '.mode == "offset" and (.records | length) == 20 and .records[0].offset >= $s
    and ([.records[].offset] | . == sort) and all(.records[]; .partition == 0 and .value.encoding == "json"
    and .schema == "trade.v1" and .schema_error == null and .timestamp_type == "create"
    and any(.headers[]; .key == "ce_type"))' <<<"$m" >/dev/null
}
messages_newest() {
  api viewer "/topics/$T/messages?limit=30" '.mode == "newest" and (.records | length) == 30 and (.ranges | length) == 6
    and ([.records[].partition] | unique | length) > 1' >/dev/null
}
messages_by_time() {
  local since=$(( ($(date +%s) - 120) * 1000 ))
  api viewer "/topics/$T/messages?timestamp=$since&limit=20" \
    '.mode == "timestamp" and (.records | length) > 0 and all(.records[]; .timestamp >= '"$since"')' >/dev/null
}
messages_by_key() {
  local key m
  key="$(cat "$JAR_DIR/key")"
  [[ -n "$key" && "$key" != null ]] || { echo "    no key from the offset read" >&2; return 1; }
  m="$(api viewer "/topics/$T/messages?key=$key&limit=10")" || return 1
  printf '    key %s -> partition %s (murmur2 mod 6), %s records in the last %s read\n' "$key" \
    "$(jq .key_partition <<<"$m")" "$(jq '.records | length' <<<"$m")" "$(jq .scanned <<<"$m")" >&2
  # The key came from partition 0, so Java's partitioner must put it there.
  jq -e --arg k "$key" '.key_partition == 0 and (.ranges | length) == 1 and (.records | length) > 0
    and all(.records[]; .key.data == $k and .partition == 0)' <<<"$m" >/dev/null
}
messages_filter() {
  local key
  key="$(cat "$JAR_DIR/key")"
  api viewer "/topics/$T/messages?partition=0&filter=%2Fsecurity_id%3D$key&limit=10" \
    "(.records | length) > 0 and .scanned <= 10000 and all(.records[]; .value.data.security_id == \"$key\")" >/dev/null
}
tail_streams() { # an SSE tail through oauth2-proxy and kgateway, ended by the BFF after 8 s
  local out="$JAR_DIR/tail.sse"
  _ex_oidc_curl -N --max-time 30 -b "$JAR_DIR/viewer" -H 'Accept: text/event-stream' \
    "$EX11_CONSOLE_URL/api/tail/$T?seconds=8" -o "$out" || true
  printf '    events: start %s, records %s (%s records), end %s\n' "$(grep -c '^event: start' "$out")" \
    "$(grep -c '^event: records' "$out")" \
    "$(sed -n 's/^data: //p' "$out" | jq -s '[.[] | .records? // [] | length] | add // 0')" \
    "$(grep -c '^event: end' "$out")" >&2
  grep -q '^event: start' "$out" && grep -q '^event: records' "$out" && grep -q '^event: end' "$out"
}
tail_moves_no_offsets() { api_status viewer /groups/ex11.console.reader 404; }
tail_limit() { # 3 open tails, then a 4th for the same user is refused
  local pids=() _ got
  for _ in 1 2 3; do
    _ex_oidc_curl -N --max-time 30 -b "$JAR_DIR/viewer" -o /dev/null "$EX11_CONSOLE_URL/api/tail/$T?seconds=12" &
    pids+=("$!")
  done
  sleep 5
  got="$(_ex_oidc_curl -b "$JAR_DIR/viewer" -o "$JAR_DIR/fourth" -w '%{http_code}' "$EX11_CONSOLE_URL/api/tail/$T?seconds=5" || true)"
  wait "${pids[@]}" 2>/dev/null || true
  printf '    4th tail: HTTP %s %s\n' "$got" "$(head -c 200 "$JAR_DIR/fourth")" >&2
  [[ "$got" == 429 ]]
}
groups_running() { # both verification groups Stable with a member (up to 150 s)
  local deadline=$((SECONDS + 150)) g
  while :; do
    g="$(api viewer /groups 2>/dev/null || echo '[]')"
    if jq -e --arg a "$G_CLASSIC" --arg b "$G_CONSUMER" '[.[] | select((.id == $a or .id == $b) and .state == "Stable" and .members >= 1)] | length == 2' <<<"$g" >/dev/null; then
      jq -r --arg a "$G_CLASSIC" --arg b "$G_CONSUMER" '.[] | select(.id == $a or .id == $b) | "    \(.id): \(.protocol), \(.state), \(.members) member(s), assignor \(.assignor), coordinator \(.coordinator)"' <<<"$g" >&2
      return 0
    fi
    (( SECONDS < deadline )) || { jq -c . <<<"$g" >&2; cat "$JAR_DIR"/*.log >&2 2>/dev/null; return 1; }
    sleep 5
  done
}
group_lag() { # <group> <protocol>: every partition of T assigned, committed, with a lag
  local d
  d="$(api viewer "/groups/$1")" || return 1
  printf '    %s: total lag %s; %s\n' "$1" "$(jq .total_lag <<<"$d")" \
    "$(jq -c '[.partitions[] | "\(.partition):\(.lag)"] | join(" ")' <<<"$d")" >&2
  jq -e --arg t "$T" --arg p "$2" '.group.protocol == $p and (.group.members | length) == 1
    and ([.partitions[] | select(.topic == $t)] | length) == 6
    and all(.partitions[] | select(.topic == $t); .committed != null and .lag != null and .log_end != null and .member_id != null)
    and .total_lag > 0' <<<"$d" >/dev/null
}
group_history() { # Kafka Exporter's lag series reach Prometheus (scrape interval; up to 150 s)
  local deadline=$((SECONDS + 150))
  while :; do
    api viewer "/groups/$G_CLASSIC" '(.history.total | length) > 0 and (.history.partitions | length) == 6' >/dev/null 2>&1 && return 0
    (( SECONDS < deadline )) || return 1
    sleep 10
  done
}
schema_view() {
  api viewer "/topics/$T" '.schema == "trade.v1"' >/dev/null \
    && api viewer /schemas/trade.v1 '.name == "trade.v1" and (.url | endswith("/trade.v1.json")) and .schema.type == "object"' >/dev/null
}
acl_view() {
  api viewer "/topics/$T" '[.acls[] | select(.user == "ex-11-kafka-markets-market-sim" and (.operations | index("Write")))] | length == 1' >/dev/null \
    && api viewer "/topics/$T" '[.acls[] | select(.user == "ex-11-kafka-markets-auditor" and (.operations | index("Read")))] | length == 1' >/dev/null \
    && api viewer /acls '[.users[].name] | contains(["ex-11-kafka-markets-market-sim", "ex-11-kafka-markets-console-bff", "ex-11-kafka-markets-auditor", "ex-11-kafka-markets-lab", "ex-11-kafka-markets-lake-sink"])' >/dev/null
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
bff_status() { # <expected> [curl args...]: GET /api/topics (BFF_PATH overrides)
  local want="$1" got; shift
  got="$(curl -s -o /dev/null -w '%{http_code}' "$@" "$BFF${BFF_PATH:-/api/topics}")"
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
broker_experiments_refuse() { # K.6b: before they touch anything
  local id out
  for id in D1 D2 O1 O2 O4; do
    if out="$(env -u EX11_DISRUPTIVE "$EX_DIR/experiments/$id.sh" 2>&1)" || [[ "$out" != *EX11_DISRUPTIVE=1* ]]; then
      printf '    %s: %s\n' "$id" "$out" >&2; return 1
    fi
  done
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

ex_log "Console (K.2b): messages, live tail, consumer groups, schemas, ACLs"
start_groups
check "viewer: messages of $T/0 from an offset (20 in order, decoded JSON valid against trade.v1, CloudEvents headers)" messages_by_offset
check "viewer: the newest 30 messages of $T across its 6 partitions" messages_newest
check "viewer: messages of $T since a timestamp (ListOffsets by time)" messages_by_time
check "viewer: messages by key read only the key's murmur2 partition (= the partition it was found on)" messages_by_key
check "viewer: the content filter /security_id=<key> returns only that security, within the 10k scan bound" messages_filter
check "viewer: a live tail streams start, records and end events (SSE through kgateway and oauth2-proxy)" tail_streams
check "the tails moved no offsets: the console's reader group ex11.console.reader doesn't exist (404)" tail_moves_no_offsets
check "viewer: a 4th live tail while 3 are open is refused (429)" tail_limit
check "groups $G_CLASSIC and $G_CONSUMER are Stable with one member each" groups_running
check "viewer: $G_CLASSIC (classic) has lag on each of the 6 partitions of $T, all assigned" group_lag "$G_CLASSIC" classic
check "viewer: $G_CONSUMER (consumer, KIP-848) has lag on each of the 6 partitions of $T, all assigned" group_lag "$G_CONSUMER" consumer
check "viewer: $G_CLASSIC's lag history from Kafka Exporter (Prometheus), per partition" group_history
check "viewer: $T's schema is trade.v1, served from Git" schema_view
check "viewer: ACLs: market-sim writes and the auditor reads $T; the 5 ex11 KafkaUsers are listed" acl_view
check "the admin ($(console_user admin)) signs in and is kafka-admin" admin_signs_in

AUDIT=ex11.lab.audit.v1
ex_log "Console (K.3a): admin actions on a scratch topic and a group, each in $AUDIT"
RUN="$(date +%s)"
S="ex11.scratch.verify.k3a-$RUN"
G_RESET="ex11.lab.verify.reset-$RUN"
api_send() { # <role> <method> <path> <json> [extra curl args...]: through oauth2-proxy; the body in $JAR_DIR/send, the status on stdout
  local role="$1" method="$2" path="$3" data="$4" out status sent try; shift 4
  # Retried only if the request was never sent (no connection to the remote kind host), so it is never applied twice.
  for try in 1 2 3; do
    rm -f "$JAR_DIR/send"
    out="$(_ex_oidc_curl -c "$JAR_DIR/$role" -b "$JAR_DIR/$role" -X "$method" -H 'Accept: application/json' \
      -H 'Content-Type: application/json' "$@" --data "$data" -o "$JAR_DIR/send" -w '%{http_code} %{size_request}\n' \
      "$EX11_CONSOLE_URL/api$path" || true)"
    out="${out##*$'\n'}"
    status="${out%% *}" sent="${out##* }"
    [[ -n "$status" ]] || status=000
    [[ "$status" == 000 && "${sent:-0}" == 0 ]] || break
    printf '    %s /api%s as %s: no connection (attempt %s of 3)\n' "$method" "$path" "$role" "$try" >&2
    sleep 5
  done
  printf '%s\n' "$status"
}
sends() { # <role> <expected status> <method> <path> <json> [jq predicate on the answer]
  local got
  got="$(api_send "$1" "$3" "$4" "$5" -H 'X-Requested-By: kafka-console')"
  printf '    %s %s as %s: HTTP %s %s\n' "$3" "$4" "$1" "$got" "$(head -c 300 "$JAR_DIR/send")" >&2
  [[ "$got" == "$2" ]] && jq -e "${6:-.}" "$JAR_DIR/send" >/dev/null
}
admin_creates() {
  sends admin 200 POST /topics '{"name":"'"$S"'","partitions":3,"configs":{"retention.bytes":"4194304"}}' '.created.partitions == 3' \
    && api viewer "/topics/$S" '(.partitions | length) == 3 and .gitops == null
      and (.configs | any(.name == "retention.bytes" and .value == "4194304"))
      and (.configs | any(.name == "segment.bytes" and .value == "4194304"))' >/dev/null
}
admin_alters() { # AlterConfigs replaces every override: the BFF must keep segment.bytes and retention.bytes
  sends admin 200 PATCH "/topics/$S/configs" '{"configs":{"retention.ms":"3600000","min.insync.replicas":"1"}}' \
    '.after["retention.ms"] == "3600000"' \
    && api viewer "/topics/$S" '[.configs[] | select(.name == "retention.ms" or .name == "min.insync.replicas"
      or .name == "segment.bytes" or .name == "retention.bytes") | "\(.name)=\(.value)"] | sort
      == ["min.insync.replicas=1", "retention.bytes=4194304", "retention.ms=3600000", "segment.bytes=4194304"]' >/dev/null
}
admin_adds_partitions() {
  sends admin 200 POST "/topics/$S/partitions" '{"count":4,"confirm":"'"$S"'"}' '.partitions.after == 4 and (.warning | contains("murmur2"))' \
    && api viewer "/topics/$S" '(.partitions | length) == 4' >/dev/null
}
admin_produces() { # 20 records into partition 0
  local i
  for i in $(seq 1 20); do
    [[ "$(api_send admin POST "/topics/$S/produce" '{"partition":0,"key":"k'"$i"'","value":"{\"n\":'"$i"'}"}' \
      -H 'X-Requested-By: kafka-console')" == 200 ]] || { head -c 300 "$JAR_DIR/send" >&2; return 1; }
  done
  api viewer "/topics/$S/partitions/0" '.partition.log_start_offset == 0 and .partition.log_end_offset == 20' >/dev/null
}
admin_deletes_records() { # the log start offset of partition 0 moves from 0 to 6
  sends admin 200 POST "/topics/$S/delete-records" '{"confirm":"'"$S"'","partitions":[{"partition":0,"offset":6}]}' \
    '.before[0].log_start_offset == 0 and .after[0].log_start_offset == 6' \
    && api viewer "/topics/$S/partitions/0" '.partition.log_start_offset == 6 and .partition.records == 14' >/dev/null
}
start_reset_group() { # a group that reads S for 45 s, then leaves: committed offsets, no members
  lab lab consume --group "$G_RESET" --topic "$S" --seconds 45 --rate 20 >"$JAR_DIR/reset.log" 2>&1 &
  RESET_PID="$!"
}
reset_group_stable() {
  local deadline=$((SECONDS + 120))
  until api viewer "/groups/$G_RESET" '.group.state == "Stable"' >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { cat "$JAR_DIR/reset.log" >&2; return 1; }
    sleep 3
  done
}
reset_refused_while_running() {
  sends admin 409 POST "/groups/$G_RESET/reset-offsets" '{"topic":"'"$S"'","to":"earliest","confirm":"'"$G_RESET"'"}' \
    '.error | contains("empty")'
}
reset_group_empty() { # the reader ran its 45 s and left: the group is Empty, partition 0 committed at the log end
  local rc=0
  wait "$RESET_PID" || rc=1
  RESET_PID=""
  cat "$JAR_DIR/reset.log" >&2
  (( rc == 0 )) || return 1
  api viewer "/groups/$G_RESET" '.group.state == "Empty" and any(.partitions[]; .partition == 0 and .committed == 20)' >/dev/null
}
admin_resets_offsets() { # preview, then commit earliest: partition 0 goes back to the new log start (6)
  api viewer "/groups/$G_RESET/reset-offsets?topic=$S&to=earliest" \
    '.empty and any(.partitions[]; .partition == 0 and .committed == 20 and .to == 6)' >/dev/null \
    && sends admin 200 POST "/groups/$G_RESET/reset-offsets" '{"topic":"'"$S"'","to":"earliest","confirm":"'"$G_RESET"'"}' \
      'any(.after[]; .partition == 0 and .offset == 6)' \
    && api viewer "/groups/$G_RESET" 'any(.partitions[]; .partition == 0 and .committed == 6 and .lag == 14)' >/dev/null
}
admin_deletes_topic() { # a wrong confirmation is refused first
  sends admin 400 DELETE "/topics/$S" '{"confirm":"nope"}' \
    && sends admin 200 DELETE "/topics/$S" '{"confirm":"'"$S"'"}' '.deleted.partitions == 4 and .deleted.records == 14' \
    && api_status viewer "/topics/$S" 404
}
csrf_refused() { # no X-Requested-By header: 403 before the token is even looked at
  local got
  got="$(api_send admin POST /topics '{"name":"'"$S"'-csrf","partitions":1}')"
  printf '    POST /topics without the header: HTTP %s %s\n' "$got" "$(head -c 200 "$JAR_DIR/send")" >&2
  [[ "$got" == 403 ]]
}
audit_has_every_action() { # this run's records (the filter matches its run id), valid against audit.v1
  local a
  a="$(api viewer "/topics/$AUDIT/messages?limit=500&filter=$RUN")" || return 1
  printf '    %s records of this run: %s\n' "$(jq '.records | length' <<<"$a")" \
    "$(jq -c '[.records[].value.data | "\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg admin "$(console_user admin)" --arg viewer "$(console_user viewer)" '
    [.records[].value.data] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null and any(.headers[]; .key == "ce_type"))
    and ([$r[] | select(.result == "ok" and .username == $admin) | .action] | unique)
        == ["add-partitions", "alter-configs", "create-topic", "delete-records", "delete-topic", "produce", "reset-offsets"]
    and ([$r[] | select(.action == "produce" and .result == "ok")] | length) == 20
    and any($r[]; .action == "delete-records" and .result == "ok"
        and (.before | any(.log_start_offset == 0)) and (.after | any(.log_start_offset == 6)))
    and any($r[]; .action == "reset-offsets" and .result == "denied" and .username == $admin)
    and any($r[]; .action == "create-topic" and .result == "denied" and .username == $viewer and (.roles == ["kafka-viewer"]))
    and any($r[]; .action == "delete-topic" and .result == "error" and (.message | contains("confirm")))' <<<"$a" >/dev/null
}

check "admin: creates scratch topic $S (3 partitions, retention.bytes 4 MiB, 4 MiB segments)" admin_creates
check "admin: alters its retention.ms and min.insync.replicas; the other overrides stay" admin_alters
check "admin: adds a partition (3 -> 4), with the key -> partition warning" admin_adds_partitions
check "admin: produces 20 records to $S/0" admin_produces
check "admin: deletes the records of $S/0 before offset 6: the log start offset moves 0 -> 6" admin_deletes_records
start_reset_group
check "group $G_RESET (an ex11-lab reader of $S) is Stable" reset_group_stable
check "admin: resetting a group with members is refused (409)" reset_refused_while_running
check "the reader left: $G_RESET is Empty, with $S/0 committed at 20" reset_group_empty
check "admin: resets the empty group to earliest (preview, then commit): $S/0 committed 20 -> 6, lag 14" admin_resets_offsets

ex_log "Console negative checks (K.3a): the BFF refuses viewers, cross-site requests and changes outside the scratch rules"
check "viewer: creating a scratch topic is refused (403)" \
  sends viewer 403 POST /topics '{"name":"'"$S"'-viewer","partitions":1}' '.error | contains("kafka-admin")'
check "viewer: deleting records is refused (403)" \
  sends viewer 403 POST "/topics/$T/delete-records" '{"confirm":"'"$T"'","partitions":[{"partition":0}]}'
check "admin: a change without the X-Requested-By header is refused (403, CSRF)" csrf_refused
check "admin: altering GitOps topic $T is refused (403: not a scratch topic)" \
  sends admin 403 PATCH "/topics/$T/configs" '{"configs":{"retention.ms":"3600000"}}' '.error | contains("not a scratch topic")'
check "admin: a scratch topic over the budget (12 x 32 MiB) is refused (403)" \
  sends admin 403 POST /topics '{"name":"'"$S"'-big","partitions":12,"configs":{"retention.bytes":"33554432"}}' '.error | contains("budget")'
check "admin: deleting records from the audit trail is refused (403)" \
  sends admin 403 POST "/topics/$AUDIT/delete-records" '{"confirm":"'"$AUDIT"'","partitions":[{"partition":0}]}'
check "admin: deletes $S (a wrong typed confirmation is refused first, 400)" admin_deletes_topic
check "every action of this run is in $AUDIT: 7 kinds ok, the refusals denied or error, valid audit.v1 with CloudEvents headers" \
  audit_has_every_action

ex_log "Console (K.3b): the Lab area, over ex11.lab.control.v1 and ex11.lab.state.v1"
LAB_OFF0="$(audit_end)" || ex_die "reading the audit topic's end offset failed."
LAB_PATH=/lab/market-sim
ms() { api viewer /lab '.components[] | select(.name == "market-sim")'; } # market-sim's spec, desired and status
lab_until() { # <seconds> <jq predicate on ms>: poll the Lab view
  local deadline=$((SECONDS + $1)) m=""
  while (( SECONDS < deadline )); do
    m="$(ms 2>/dev/null)" && jq -e "$2" <<<"$m" >/dev/null && {
      printf '    generation %s, status %s\n' "$(jq -c .generation <<<"$m")" \
        "$(jq -c '.instances[0] | {phase, observed_generation, in_sync, age_s, pending,
          effective: (.effective | {running, rate, speed, universe})}' <<<"$m")" >&2
      return 0
    }
    sleep 2
  done
  printf '    not reached in %ss: %s\n' "$1" "$(jq -c '{generation, control, instances}' <<<"$m" 2>/dev/null | head -c 600)" >&2
  ms >/dev/null || true # on failure, api prints the HTTP status and body
  return 1
}
IN_SYNC='.instances[0].in_sync and .instances[0].age_s < 30'
trades_end() { api viewer "/topics/$T" '[.partitions[].log_end_offset] | add'; }
lab_view() {
  lab_until 30 '.control != null and .desired.universe != null and (.instances | length) == 1
    and .instances[0].instance == "market-sim-0" and .instances[0].phase == "running" and '"$IN_SYNC" \
    && ms >"$JAR_DIR/lab-start.json" \
    && api viewer /lab '.loaded and .platform.prometheus and .platform.metrics_reporter.brokers_reporting == 3
      and .platform.cruise_control.enabled == false' >/dev/null
}
lab_stops() { # running=false: phase stopped, and no trades for 10 s
  local a b
  sends admin 200 PATCH "$LAB_PATH" '{"spec":{"running":false}}' '.disruptive == []' \
    && lab_until 30 '.instances[0].phase == "stopped" and '"$IN_SYNC" || return 1
  sleep 3; a="$(trades_end)" || return 1
  sleep 10; b="$(trades_end)" || return 1
  printf '    %s log end: %s, 10 s later %s\n' "$T" "$a" "$b" >&2
  [[ "$a" == "$b" ]]
}
lab_starts_live() { # running, rate and speed in one change, applied live; trades flow again
  local a
  a="$(trades_end)" || return 1
  sends admin 200 PATCH "$LAB_PATH" '{"spec":{"running":true,"rate":400,"speed":20}}' '.pending_until_next_day == []' \
    && lab_until 45 '.instances[0].phase == "running" and .instances[0].effective.rate == 400
      and .instances[0].effective.speed == 20 and '"$IN_SYNC" \
    && sleep 5 && (( $(trades_end) > a ))
}
lab_universe() { # disruptive: refused without the typed confirmation, then pending until the next simulated day
  sends admin 400 PATCH "$LAB_PATH" '{"spec":{"universe":150}}' '.error | contains("universe")' \
    && sends admin 200 PATCH "$LAB_PATH" '{"spec":{"universe":150},"confirm":"market-sim"}' \
      '.disruptive == ["universe"] and .pending_until_next_day == ["universe"]' \
    && lab_until 30 '.instances[0].pending.universe == 150 and .instances[0].effective.universe != 150
      and .desired.universe == 150 and '"$IN_SYNC"
}
lab_survives_restarts() { # market-sim and the BFF re-read the control topic; nothing changes
  local g
  g="$(ms | jq .generation)" || return 1
  kubectl -n "$EX_NAMESPACE" delete pod market-sim-0 --wait=true >/dev/null \
    && kubectl -n "$EX_NAMESPACE" rollout status statefulset/market-sim --timeout=180s >/dev/null \
    && kubectl -n "$EX_NAMESPACE" rollout restart deployment/kafka-console >/dev/null \
    && kubectl -n "$EX_NAMESPACE" rollout status deployment/kafka-console --timeout=180s >/dev/null \
    && lab_until 120 '.generation == '"$g"' and .instances[0].phase == "running" and .instances[0].effective.rate == 400
      and .instances[0].effective.speed == 20 and .instances[0].pending.universe == 150 and .instances[0].age_s < 10
      and .instances[0].in_sync'
}
lab_presets() { # burst is live; small-fast changes the universe, so it needs the confirmation
  sends admin 400 POST "$LAB_PATH/presets/small-fast" '{}' '.error | contains("confirm")' \
    && sends admin 200 POST "$LAB_PATH/presets/burst" '{}' '.spec.rate == 2000 and .spec.universe == 150' \
    && lab_until 30 '.instances[0].effective.rate == 2000 and '"$IN_SYNC"
}
lab_resets() { # a tombstone: every field back to the Git default, nothing pending
  sends admin 400 DELETE "$LAB_PATH" '{}' '.error | contains("universe")' \
    && sends admin 200 DELETE "$LAB_PATH" '{"confirm":"market-sim"}' '.reset and .spec == {}' \
    && lab_until 30 '.control.reset and .control.spec == {} and .desired == .defaults
      and (.instances[0].effective | {rate, speed, universe}) == (.defaults | {rate, speed, universe})
      and (.instances[0].pending // {}) == {} and '"$IN_SYNC"
}
lab_restores() { # the deploy's spec again, as the next generation
  local spec
  spec="$(jq -c '.control.spec' "$JAR_DIR/lab-start.json")" || return 1
  sends admin 200 PATCH "$LAB_PATH" '{"spec":'"$spec"',"confirm":"market-sim"}' \
    && lab_until 30 '.control.spec == '"$spec"' and .control.reset == false and '"$IN_SYNC"
}
lab_audited() { # this run's Lab records in the audit topic
  local a
  a="$(api viewer "/topics/$AUDIT/messages?partition=0&offset=$LAB_OFF0&limit=500&filter=lab/market-sim")" || return 1
  printf '    scanned %s of %s, incomplete %s, ranges %s\n' "$(jq .scanned <<<"$a")" "$(jq .scan_limit <<<"$a")" \
    "$(jq .incomplete <<<"$a")" "$(jq -c '.ranges' <<<"$a")" >&2
  printf '    %s Lab records: %s\n' "$(jq '.records | length' <<<"$a")" \
    "$(jq -c '[.records[].value.data | "\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg admin "$(console_user admin)" --arg viewer "$(console_user viewer)" '
    [.records[].value.data | select(.target == "lab/market-sim")] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null)
    and ([$r[] | select(.result == "ok" and .username == $admin) | .action] | unique) == ["lab-preset", "lab-reset", "lab-update"]
    and ([$r[] | select(.action == "lab-update" and .result == "ok")] | length) == 4
    and any($r[]; .action == "lab-update" and .result == "ok" and .after.spec.running == false and .before.generation != null)
    and any($r[]; .action == "lab-reset" and .result == "ok" and .after.reset)
    and any($r[]; .action == "lab-update" and .result == "denied" and .username == $viewer)
    and any($r[]; .action == "lab-update" and .result == "error" and (.message | contains("control.v1")))
    and any($r[]; .action == "lab-preset" and .result == "error" and (.message | contains("confirm")))' <<<"$a" >/dev/null
}

check "viewer: the Lab shows market-sim's spec next to its status (market-sim-0 running, in sync) and the platform switches" lab_view
check "viewer: changing the Lab is refused (403)" \
  sends viewer 403 PATCH "$LAB_PATH" '{"spec":{"rate":300}}' '.error | contains("kafka-admin")'
check "admin: a spec outside control.v1.json is refused (rate 5000: 400)" \
  sends admin 400 PATCH "$LAB_PATH" '{"spec":{"rate":5000}}' '.error | contains("control.v1")'
check "admin: acks=1 without a delivery mode that allows it is refused (400)" \
  sends admin 400 PATCH "$LAB_PATH" '{"spec":{"acks":"1"}}'
check "admin: stops production: market-sim reports stopped, and $T doesn't grow for 10 s" lab_stops
check "admin: starts it with rate 400 and speed 20 in one change, applied live; $T grows again" lab_starts_live
check "admin: universe 150 needs the typed confirmation, then is pending until the next simulated day" lab_universe
check "the settings survive restarts of market-sim and of the BFF (same generation, rate, speed, pending universe)" lab_survives_restarts
check "admin: preset burst applies live (rate 2000); small-fast without the confirmation is refused (400)" lab_presets
check "admin: reset to the Git defaults (a tombstone; refused without the confirmation first): nothing pending" lab_resets
check "admin: the deploy's spec is restored" lab_restores
check "every Lab change of this run is in $AUDIT (lab-update, lab-preset, lab-reset ok; the refusals denied or error)" lab_audited

ex_log "Console (K.4a): lake-sink, market-auditor and the lake"
LAKE_OFF0="$(audit_end)" || ex_die "reading the audit topic's end offset failed."
SINK_PATH=/lab/lake-sink
AUD_PATH=/lab/auditor
comp() { api viewer /lab '.components[] | select(.name == "'"$1"'")'; } # a component's spec, desired and status
comp_until() { # <component> <seconds> <jq predicate on comp>
  local deadline=$((SECONDS + $2)) m=""
  while (( SECONDS < deadline )); do
    m="$(comp "$1" 2>/dev/null)" && jq -e "$3" <<<"$m" >/dev/null && {
      printf '    %s: generation %s, %s\n' "$1" "$(jq -c .generation <<<"$m")" "$(jq -c '.instances[0] | {phase,
        observed_generation, in_sync, age_s, lag: .consumer.lag, paused: .consumer.paused}' <<<"$m")" >&2
      return 0
    }
    sleep 3
  done
  printf '    %s: not reached in %ss: %s\n' "$1" "$2" "$(jq -c '{generation, instances: [.instances[] | {phase,
    observed_generation, in_sync, age_s, message, lag: .consumer.lag}]}' <<<"$m" 2>/dev/null | head -c 600)" >&2
  return 1
}
SYNCED='.instances[0].in_sync and .instances[0].age_s < 30'
consumers_view() {
  comp_until lake-sink 90 '.instances[0].instance == "lake-sink-0" and .instances[0].phase == "running"
      and .instances[0].consumer.group == "ex11.lake-sink" and (.instances[0].consumer.partitions | length) == 6
      and .desired.rotate_s == .defaults.rotate_s and '"$SYNCED" \
    && comp_until auditor 90 '.instances[0].instance == "market-auditor-0" and .instances[0].phase == "running"
      and .instances[0].consumer.protocol == "assign" and (.instances[0].consumer.partitions | length) == 15 and '"$SYNCED"
}
scraped() { # through PodMonitor ex11-lab (15 s interval)
  local deadline=$((SECONDS + 120)) s=""
  while (( SECONDS < deadline )); do
    s="$(api viewer /lab .platform.scrapes)" \
      && jq -e '[.[] | select(.up) | .pod] | index("lake-sink-0") != null and index("market-auditor-0") != null
        and index("lab-consumer-0") != null and index("lab-consumer-7") != null' <<<"$s" >/dev/null \
      && { printf '    %s\n' "$(jq -c . <<<"$s")" >&2; return 0; }
    sleep 5
  done
  printf '    scrapes: %s\n' "$s" >&2
  return 1
}
market_day() { # market-sim produces: not in the 5-minute night between simulated days
  comp_until market-sim 360 '.instances[0].phase == "running"'
}
sink_fast_batches() { # the batch boundaries need the typed confirmation; then a batch per 20 s of record time
  sends admin 400 PATCH "$SINK_PATH" '{"spec":{"rotate_s":20}}' '.error | contains("rotate_s")' \
    && sends admin 200 PATCH "$SINK_PATH" '{"spec":{"rotate_s":20},"confirm":"lake-sink"}' '.disruptive == ["rotate_s"]' \
    && comp_until lake-sink 30 '.instances[0].effective.rotate_s == 20 and '"$SYNCED"
}
cov() { api viewer "/lake/coverage?topic=$T"; }
cov_line() { jq -c '{clean, objects, partitions: [.partitions[] | {partition, first, last, batches, committed, gaps,
  overlaps, committed_not_in_lake}]}' <<<"$1" | head -c 1200; }
lake_lands() { # objects for every partition of trades, the coverage clean (a batch opened at 300 s closes first)
  local deadline=$((SECONDS + 720)) c=""
  while (( SECONDS < deadline )); do
    c="$(cov 2>/dev/null)" && jq -e '.clean and (.partitions | length) == 6
        and all(.partitions[]; .objects > 0 and .committed != null)' <<<"$c" >/dev/null && {
      printf '    %s\n' "$(cov_line "$c")" >&2
      printf '%s' "$c" >"$JAR_DIR/coverage.json"
      return 0
    }
    sleep 10
  done
  printf '    not reached in 720 s: %s\n' "$(cov_line "$c" 2>/dev/null)" >&2
  return 1
}
lake_in_rustfs() { # the same objects, listed with RustFS's root keys
  local n
  n="$(ex_rustfs_ls "$BUCKET" "raw/$T/" | grep -c '\.parquet$' || true)"
  printf '    %s Parquet objects under s3://%s/raw/%s/ (rc ls as root); the console counted %s\n' \
    "$n" "$BUCKET" "$T" "$(jq .objects "$JAR_DIR/coverage.json")" >&2
  (( n > 0 && n >= $(jq .objects "$JAR_DIR/coverage.json") ))
}
parquet_preview() { # browse date= and hour= to an object: DECIMAL prices, the batch in the metadata, rows
  local p key
  p="$(api viewer "/lake?prefix=raw/$T/" '.prefixes[0]')" \
    && p="$(api viewer "/lake?prefix=$p" '.prefixes[0]')" \
    && key="$(api viewer "/lake?prefix=$p" '.objects[0].key')" || return 1
  api viewer "/lake/object?key=$key" '.rows > 0 and (.preview | length) > 0 and .name.partition != null
    and any(.columns[]; .name == "price" and (.logical // "" | test("Decimal")))
    and .metadata["ex11.topic"] == "'"$T"'" and .metadata["ex11.first_offset"] == (.name.first | tostring)
    and .preview[0].kafka_offset >= .name.first and .preview[0].kafka_offset <= .name.last' >/dev/null \
    && printf '    %s: %s\n' "$key" "$(api viewer "/lake/object?key=$key" '{rows, compression, created_by,
      first: (.preview[0] | {event_id, price, kafka_offset})}' | jq -c .)" >&2
}
sink_crash_recovers() { # a crash with records in the open batches; the restart replays from the committed offsets
  local open before c="" deadline uid
  open="$(comp lake-sink | jq '[.instances[0].consumer.partitions[] | .batch_records // 0] | add')"
  before="$(cov)" && uid="$(kubectl -n "$EX_NAMESPACE" get pod lake-sink-0 -o jsonpath='{.metadata.uid}')" || return 1
  printf '    killing lake-sink-0 with %s records in its open batches\n' "$open" >&2
  (( open > 0 )) || return 1
  ex11_kill_pod lake-sink-0 || return 1
  deadline=$((SECONDS + 180))
  until [[ "$(kubectl -n "$EX_NAMESPACE" get pod lake-sink-0 -o jsonpath='{.metadata.uid} {.status.containerStatuses[0].ready}' 2>/dev/null)" =~ ^[a-z0-9-]+\ true$ ]] \
    && [[ "$(kubectl -n "$EX_NAMESPACE" get pod lake-sink-0 -o jsonpath='{.metadata.uid}')" != "$uid" ]]; do
    (( SECONDS < deadline )) || { printf '    lake-sink-0 not back in 180 s\n' >&2; return 1; }
    sleep 3
  done
  # Every partition uploads past where the old pod stopped, and the lake stays clean.
  # shellcheck disable=SC2016 # jq's own variables
  local past='.clean and all(.partitions[]; . as $p | .last > ([$b.partitions[] | select(.partition == $p.partition) | .last // -1] | first))'
  # A night (5 minutes without records) can start meanwhile: no batch closes until the next day.
  deadline=$((SECONDS + 600))
  while (( SECONDS < deadline )); do
    c="$(cov 2>/dev/null)" && jq -e --argjson b "$before" "$past" <<<"$c" >/dev/null && break
    sleep 10
  done
  printf '    after the restart: %s\n' "$(cov_line "$c")" >&2
  jq -e --argjson b "$before" "$past" <<<"$c" >/dev/null \
    && comp_until lake-sink 60 '.instances[0].phase == "running" and .instances[0].age_s < 15 and '"$SYNCED"
}
auditor_clean() { # nothing missing, no duplicates, no broken bars, on records of both topics (sim_date is null
  # when the view began before market-sim published its first day: it then starts at the log start)
  local r
  r="$(api viewer /auditor/report)" || return 1
  printf '    %s\n' "$(jq -c '{clean, view: (.view | {sim_date, from_day_start, partitions}), topics: (.topics
    | map_values({records, keys, missing, duplicates, reordered, baseline_keys, poison, p99_s: .latency.p99_s}))}' <<<"$r")" >&2
  jq -e '.clean and .topics["'"$T"'"].records > 0 and .topics["'"$Q"'"].records > 0' <<<"$r" >/dev/null
}
group() { api viewer /groups/ex11.lake-sink; }
sink_pause_grows_lag() { # pause keeps the partitions: no rebalance, commits frozen, lag grows
  local a b
  sends admin 200 PATCH "$SINK_PATH" '{"spec":{"running":false}}' '.disruptive == []' \
    && comp_until lake-sink 30 '.instances[0].phase == "paused" and .instances[0].consumer.paused and '"$SYNCED" || return 1
  sleep 5
  a="$(group)" || return 1
  sleep 20
  b="$(group)" || return 1
  printf '    paused: lag %s -> %s in 20 s; committed %s -> %s; members %s\n' "$(jq .total_lag <<<"$a")" \
    "$(jq .total_lag <<<"$b")" "$(jq -c '[.partitions[].committed]' <<<"$a")" "$(jq -c '[.partitions[].committed]' <<<"$b")" \
    "$(jq -c '[.group.members[]?.client_id]' <<<"$b")" >&2
  (( $(jq .total_lag <<<"$b") > $(jq .total_lag <<<"$a") )) \
    && [[ "$(jq -c '[.partitions[].committed]' <<<"$a")" == "$(jq -c '[.partitions[].committed]' <<<"$b")" ]] \
    && jq -e '(.group.members | length) == 1' <<<"$b" >/dev/null
}
sink_resume_drains() { # every partition commits past the log end it had when resumed
  local ends g="" deadline
  ends="$(group | jq -c '[.partitions[] | {key: (.partition | tostring), value: .log_end}] | from_entries')" || return 1
  sends admin 200 PATCH "$SINK_PATH" '{"spec":{"running":null}}' \
    && comp_until lake-sink 30 '.instances[0].phase == "running" and (.instances[0].consumer.paused | not) and '"$SYNCED" || return 1
  deadline=$((SECONDS + 480)) # spans a night, as above
  while (( SECONDS < deadline )); do
    g="$(group)" && jq -e --argjson e "$ends" 'all(.partitions[]; .committed >= $e[.partition | tostring])' <<<"$g" >/dev/null && {
      printf '    drained: lag %s, every partition committed past %s\n' "$(jq .total_lag <<<"$g")" "$ends" >&2
      return 0
    }
    sleep 5
  done
  printf '    not drained in 480 s: resumed at %s, now %s\n' "$ends" "$(jq -c '[.partitions[] | {partition, committed}]' <<<"$g")" >&2
  return 1
}
aud_records() { api viewer /auditor/report '[.topics[].records] | add'; }
auditor_pauses() {
  local a b
  sends admin 200 PATCH "$AUD_PATH" '{"spec":{"running":false}}' \
    && comp_until auditor 30 '.instances[0].phase == "paused" and '"$SYNCED" || return 1
  sleep 3; a="$(aud_records)" || return 1
  sleep 10; b="$(aud_records)" || return 1
  printf '    paused: %s records audited, 10 s later %s\n' "$a" "$b" >&2
  [[ "$a" == "$b" ]] && api viewer /auditor/report '.running == false' >/dev/null
}
auditor_resumes() {
  local a
  a="$(aud_records)" || return 1
  sends admin 200 PATCH "$AUD_PATH" '{"spec":{"running":null}}' \
    && comp_until auditor 30 '.instances[0].phase == "running" and '"$SYNCED" && sleep 10 && (( $(aud_records) > a ))
}
auditor_view_reset() { # a new view from the start of the simulated day, still clean
  local since now
  since="$(api viewer /auditor/report .view.since)" || return 1
  now="$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)"
  sends admin 200 PATCH "$AUD_PATH" '{"spec":{"reset_view":"'"$now"'"}}' '.disruptive == []' \
    && comp_until auditor 30 '.instances[0].effective.reset_view == "'"$now"'" and '"$SYNCED" || return 1
  sleep 10
  api viewer /auditor/report '.view.since > "'"$since"'" and .view.sim_date != null and .clean
    and ([.topics[].records] | add) > 0' >/dev/null
}
consumers_reset() { # tombstones: back to the Git defaults (the sink's batch boundaries need the confirmation)
  sends admin 400 DELETE "$SINK_PATH" '{}' '.error | contains("rotate_s")' \
    && sends admin 200 DELETE "$SINK_PATH" '{"confirm":"lake-sink"}' '.reset' \
    && sends admin 200 DELETE "$AUD_PATH" '{}' '.reset' \
    && comp_until lake-sink 30 '.control.reset and .instances[0].effective == .defaults and '"$SYNCED" \
    && comp_until auditor 30 '.control.reset and .instances[0].effective == .defaults and '"$SYNCED"
}
consumers_audited() {
  local a
  a="$(api viewer "/topics/$AUDIT/messages?partition=0&offset=$LAKE_OFF0&limit=500&filter=lab/")" || return 1
  printf '    %s\n' "$(jq -c '[.records[].value.data | select(.target == "lab/lake-sink" or .target == "lab/auditor")
    | "\(.target):\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg viewer "$(console_user viewer)" '[.records[].value.data] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null)
    and any($r[]; .target == "lab/lake-sink" and .action == "lab-update" and .result == "ok" and .after.spec.running == false)
    and any($r[]; .target == "lab/lake-sink" and .action == "lab-update" and .result == "error" and (.message | contains("confirm")))
    and any($r[]; .target == "lab/lake-sink" and .result == "denied" and .username == $viewer)
    and any($r[]; .target == "lab/lake-sink" and .action == "lab-reset" and .result == "ok")
    and any($r[]; .target == "lab/auditor" and .action == "lab-update" and .result == "ok" and .after.spec.reset_view != null)
    and any($r[]; .target == "lab/auditor" and .action == "lab-reset" and .result == "ok")' <<<"$a" >/dev/null
}

check "viewer: the Lab shows lake-sink (group ex11.lake-sink, 6 partitions) and the auditor (assign, 15 partitions) running, in sync" consumers_view
check "Prometheus scrapes lake-sink-0, market-auditor-0 and the lab consumers (PodMonitor ex11-lab)" scraped
check "viewer: pausing lake-sink is refused (403)" \
  sends viewer 403 PATCH "$SINK_PATH" '{"spec":{"running":false}}' '.error | contains("kafka-admin")'
check "admin: lake-sink's rotate_s needs the typed confirmation (400), then a batch per 20 s of record time" sink_fast_batches
check "market-sim produces (a simulated day, not the night)" market_day
check "Parquet lands for every partition of $T; the console's coverage has no gaps, overlaps or committed offsets outside the lake" lake_lands
check "the objects are in RustFS (rc ls with the root keys)" lake_in_rustfs
check "viewer: a Parquet preview (DECIMAL(18,4) prices, the batch's offsets in the metadata, rows inside the batch)" parquet_preview
check "viewer: the preview of a missing object is not found (404)" \
  api_status viewer "/lake/object?key=raw/$T/date=2026-01-05/hour=14/0-0-0.parquet" 404
check "market-sim produces (a simulated day, not the night)" market_day
check "lake-sink killed mid-batch (kill -9) replays from its committed offsets: no gap, no overlapping object, nothing committed outside the lake" \
  sink_crash_recovers
check "the auditor is clean: no missing seq, no duplicates, no broken bars on $T and $Q" auditor_clean
check "market-sim produces (a simulated day, not the night)" market_day
check "admin: pausing lake-sink keeps its partitions (one member, commits frozen) and its group lag grows" sink_pause_grows_lag
check "admin: resuming lake-sink drains the lag (every partition commits past its log end at the resume)" sink_resume_drains
check "admin: pausing the auditor stops its counts" auditor_pauses
check "admin: resuming the auditor audits again" auditor_resumes
check "admin: an auditor view reset rebuilds from the start of the simulated day, still clean" auditor_view_reset
check "admin: lake-sink and the auditor reset to the Git defaults (the sink's needs the confirmation)" consumers_reset
check "every Lab change of lake-sink and the auditor is in $AUDIT (ok, denied, error)" consumers_audited

ex_log "ClickHouse (K.7a, K.7b): two ingestion paths, or three with Kafka Connect, one table each"
CH_LAB=/lab/ch-sink
ch_deployed() { kubectl -n "$EX_NAMESPACE" get statefulset ch-sink >/dev/null 2>&1; }
connect_deployed() { kubectl -n "$EX_NAMESPACE" get kafkaconnect "$CONNECT_CLUSTER" >/dev/null 2>&1; }
CH_PATHS=2 CH_TABLES=9
if connect_deployed; then CH_PATHS=3 CH_TABLES=12; fi
ch_absent() { # deployed without the tier: the page is a 404, the Lab has no ch-sink panel
  api_status viewer /clickhouse 404 \
    && api viewer /me '.clickhouse == false' >/dev/null \
    && api viewer /lab '[.components[].name] | index("ch-sink") == null' >/dev/null
}
ch_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get statefulset ch-sink -o jsonpath='{.status.readyReplicas}')" == 1 ]] \
    && tracked apps StatefulSet statefulsets ch-sink
}
ch_tables() {
  local out
  out="$(ch_schema list)" || { printf '%s\n' "$out" >&2; return 1; }
  printf '%s\n' "$out" >&2
  [[ "$(grep -c '^ *table ' <<<"$out")" == "$CH_TABLES" ]]
}
ch_reader_refused() { # the console's user may only SELECT
  local out
  if out="$(ch_schema apply clickhouse-console)"; then return 1; fi
  printf '%s\n' "$out" | tail -n 1 | cut -c1-300 >&2
  grep -q 'ACCESS_DENIED' <<<"$out"
}
ch_view_line() { jq -c '{replicas: [.replicas[] | {name, error, tables: [.tables[] | {table, rows, newest_age_ms}]}], latency, errors}' <<<"$1"; }
ch_replicas_fresh() { # both replicas, every path's table, a record younger than 30 s (a simulated night has none: wait for the day)
  local deadline=$((SECONDS + 600)) v=""
  while (( SECONDS < deadline )); do
    v="$(api viewer /clickhouse 2>/dev/null)" && jq -e --argjson n "$CH_PATHS" '(.replicas | length) == 2
        and all(.replicas[]; .error == null and (.tables | length) == $n
          and all(.tables[]; .rows > 0 and .newest_age_ms != null and .newest_age_ms < 30000))
        and (.latency | length) == $n and all(.latency[]; .records > 0 and .p99_ms < 30000)
        and (.bars | length) > 0 and all(.bars[]; .low <= .open and .open <= .high and .low <= .close and .close <= .high)' \
        <<<"$v" >/dev/null && { printf '    %s\n' "$(ch_view_line "$v")" >&2; return 0; }
    sleep 5
  done
  printf '    not reached in 600 s: %s\n' "$(ch_view_line "$v" 2>/dev/null)" >&2
  return 1
}
ch_rec_line() { jq -c '[.paths[] | {table, state, as_of, duplicates, missing, rows: ([.partitions[].rows] | add)}]' <<<"$1"; }
ch_equal() { # [offsets JSON: partition -> offset the comparison has to reach]: each table = the auditor's records
  # A night (5 minutes without records) can hold back the last batches.
  local past="${1:-null}" deadline=$((SECONDS + 720)) r=""
  while (( SECONDS < deadline )); do
    r="$(api viewer /clickhouse/reconcile 2>/dev/null)" && jq -e --argjson past "$past" --argjson n "$CH_PATHS" '(.paths | length) == $n
        and all(.paths[]; .state == "equal" and (.partitions | length) == 6
          and all(.partitions[]; .rows > 0 and .last >= (($past // {})[.partition | tostring] // 0)))' <<<"$r" >/dev/null && {
      printf '    %s\n' "$(ch_rec_line "$r")" >&2
      return 0
    }
    # A difference is final only for the Kafka engine: at-least-once, so report it and go on waiting.
    sleep 10
  done
  printf '    not equal in 720 s: %s\n' "$(ch_rec_line "$r" 2>/dev/null)" >&2
  return 1
}
ch_group() { api viewer /groups/ex11.ch-sink; }
ch_log_ends() { ch_group | jq -c '[.partitions[] | {key: (.partition | tostring), value: .log_end}] | from_entries'; }
ch_sink_crash_recovers() { # killed with open batches: the replay sends the same tokens, so no row twice
  local uid ends deadline
  uid="$(kubectl -n "$EX_NAMESPACE" get pod ch-sink-0 -o jsonpath='{.metadata.uid}')" || return 1
  ex11_kill_pod ch-sink-0 || return 1
  deadline=$((SECONDS + 180))
  until [[ "$(kubectl -n "$EX_NAMESPACE" get pod ch-sink-0 -o jsonpath='{.metadata.uid} {.status.containerStatuses[0].ready}' 2>/dev/null)" =~ ^[a-z0-9-]+\ true$ ]] \
    && [[ "$(kubectl -n "$EX_NAMESPACE" get pod ch-sink-0 -o jsonpath='{.metadata.uid}')" != "$uid" ]]; do
    (( SECONDS < deadline )) || { printf '    ch-sink-0 not back in 180 s\n' >&2; return 1; }
    sleep 3
  done
  ends="$(ch_log_ends)" && ch_equal "$ends"
}
ch_engine_group() {
  api viewer "/groups/$CH_GROUP" '(.group.members | length) == 2 and (.partitions | length) == 6' >/dev/null
}
ch_pause_is_its_own() { # ch-sink's commits freeze, the Kafka engine's go on
  local a b ea eb
  local committed='[.partitions[].committed] | add'
  sends admin 200 PATCH "$CH_LAB" '{"spec":{"running":false}}' '.disruptive == []' \
    && comp_until ch-sink 30 '.instances[0].phase == "paused" and .instances[0].consumer.paused and '"$SYNCED" || return 1
  sleep 10
  a="$(ch_group | jq "$committed")" && ea="$(api viewer "/groups/$CH_GROUP" "$committed")" || return 1
  local deadline=$((SECONDS + 420)) # spans a night
  while (( SECONDS < deadline )); do
    sleep 15
    b="$(ch_group | jq "$committed")" && eb="$(api viewer "/groups/$CH_GROUP" "$committed")" || return 1
    (( eb > ea )) && break
  done
  printf '    paused: ch-sink committed %s -> %s, the Kafka engine %s -> %s\n' "$a" "$b" "$ea" "$eb" >&2
  (( b == a && eb > ea )) && ch_group | jq -e '(.group.members | length) == 1' >/dev/null
}
ch_resumes_equal() {
  local ends
  ends="$(ch_log_ends)" || return 1
  sends admin 200 DELETE "$CH_LAB" '{}' '.reset' \
    && comp_until ch-sink 30 '.control.reset and .instances[0].phase == "running" and .instances[0].effective == .defaults and '"$SYNCED" \
    && ch_equal "$ends"
}
connect_ready() {
  kubectl -n "$EX_NAMESPACE" wait kafkaconnect/"$CONNECT_CLUSTER" kafkaconnector/"$CONNECTOR" --for=condition=Ready --timeout=60s >/dev/null \
    && tracked kafka.strimzi.io KafkaConnect kafkaconnects "$CONNECT_CLUSTER" \
    && tracked kafka.strimzi.io KafkaConnector kafkaconnectors "$CONNECTOR"
}
connect_running() { # the operator refreshes the state every 2 minutes
  local deadline=$((SECONDS + 180))
  until api viewer /clickhouse '.connect.error == null and (.connect.connectors | length) == 1 and (.connect.connectors[0]
      | .name == "trades" and .exactly_once and .state == "RUNNING" and (.tasks | length) == 1 and .tasks[0].state == "RUNNING")' >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { api viewer /clickhouse .connect >&2 || true; return 1; }
    sleep 5
  done
}
connect_absent() { api viewer /clickhouse '.connect == null and all(.paths[]; .connector == null)' >/dev/null; }
connect_crash_recovers() { # the state says "before", the INSERT may be in: the replay carries the same token
  local batch ends
  batch="$(connect_crash_inside 420)" || { printf '    no batch caught in flight\n' >&2; return 1; } # 420 s spans a night
  read -r -a batch <<<"$batch"
  printf '    killed inside the INSERT of partition %s, offsets %s-%s (rows in the table: %s)\n' "${batch[@]}" >&2
  ends="$(ch_log_ends)" && ch_equal "$ends"
}
if ch_deployed; then
  check "ch-sink-0 is ready and tracked by $EX_APP" ch_ready
  check "the $CH_TABLES tables and views exist in ClickHouse database ex11_markets" ch_tables
  check "the console's ClickHouse user can't create a table (ACCESS_DENIED)" ch_reader_refused
  check "viewer: the Kafka engine's group $CH_GROUP has a member per replica and 6 partitions" ch_engine_group
  if connect_deployed; then
    check "KafkaConnect $CONNECT_CLUSTER and its connector $CONNECTOR are Ready and tracked by $EX_APP" connect_ready
    check "viewer: the connector and its task are RUNNING, exactly once" connect_running
    check "Kafka Connect can't write the trades topic (TOPIC_AUTHORIZATION_FAILED)" \
      quiet_lab connect produce --topic "$T" --expect denied
  else
    check "deployed without Kafka Connect: no third path, no connector" connect_absent
  fi
  check "viewer: both replicas have every path's rows within 30 s of being produced, and the bars hold" ch_replicas_fresh
  check "viewer: each path's table has exactly the auditor's records (no duplicate, nothing missing)" ch_equal
  check "ch-sink killed with open batches (kill -9): the replay inserts nothing twice" ch_sink_crash_recovers
  if connect_deployed; then
    check "Kafka Connect killed inside an INSERT (kill -9): the replay inserts nothing twice" connect_crash_recovers
  fi
  check "viewer: pausing ch-sink is refused (403)" sends viewer 403 PATCH "$CH_LAB" '{"spec":{"running":false}}'
  check "admin: pausing ch-sink freezes its table only; the Kafka engine goes on" ch_pause_is_its_own
  check "admin: ch-sink reset to the Git defaults drains its lag, and every table is equal again" ch_resumes_equal
else
  check "deployed without ClickHouse: no page (404), no ch-sink in the Lab" ch_absent
fi
check "after all of it the lake is still clean" lake_lands
check "after all of it the auditor is still clean" auditor_clean

ex_log "Console (K.4b): the lab consumers, runs, the timeline and G6"
LABC_OFF0="$(audit_end)"
LABC=/lab/lab-consumer
labc() { api viewer /lab '.components[] | select(.name == "lab-consumer")'; }
labc_idle() { # 8 instances, each stopped (or out of a group after a crash), in sync, with a fresh heartbeat
  local c
  c="$(labc)" || return 1
  printf '    %s\n' "$(jq -c '[.instances[] | "\(.instance):\(.phase):\(.in_sync)"]' <<<"$c")" >&2
  jq -e '(.instances | length) == 8 and all(.instances[];
    (.phase == "stopped" or .phase == "crashed") and .in_sync and .age_s < 30 and .consumer == null)' <<<"$c" >/dev/null
}
labc_refusals() { # a viewer; an instance beyond the 8; a group outside the ACL prefix; a run into a missing topic
  sends viewer 403 PATCH "$LABC/instances/0" '{"spec":{"state":"running"}}' '.error | contains("kafka-admin")' \
    && sends admin 404 PATCH "$LABC/instances/8" '{"spec":{"state":"running"}}' \
    && sends admin 400 PATCH "$LABC/instances/0" '{"spec":{"group":"ex11.lake-sink"}}' '.error | contains("control.v1")' \
    && sends admin 404 POST /lab/runs '{"id":"verify-missing","spec":{"count":10,"target":"ex11.scratch.verify.missing"}}' \
      '.error | contains("create it first")' \
    && sends viewer 403 POST /lab/runs '{"spec":{"count":10,"target":"ex11.markets.trades.v1"}}'
}
G6_GROUP=""
g6() { # <variant> [G6.sh flags]: a short G6 (20,000 events, the action at t = 12 s, the restart at t = 24 s)
  local summary runs
  "$EX_DIR/experiments/G6.sh" --variant "$1" --count 20000 --stop-at 12 --restart-at 24 --timeout 240 "${@:2}" || return 1
  runs=("$EX_DIR"/experiments/results/G6/*.json) # named by UTC: the last is this run's
  summary="${runs[-1]}"
  printf '    %s\n' "$(jq -c '{variant, group, duplicates, gaps, moved_by_action, reassignment_s}' "$summary")" >&2
  G6_GROUP="$(jq -r .group "$summary")"
  case "$1" in
    stop) jq -e '.zero_gaps and .duplicates <= 20 and (.moved_by_action | length) == 3' "$summary" >/dev/null ;;
    static) jq -e '.zero_gaps and .consistent and .moved_by_action == []' "$summary" >/dev/null ;;
  esac
}
timeline_view() { # the viewer reads the last G6 group's timeline: its assignments, and the Lab's actions marked
  local t
  t="$(api viewer "/lab/timeline?group=$G6_GROUP&limit=2000")" || return 1
  printf '    %s\n' "$(jq -c '[.events[].kind] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$t")" >&2
  jq -e --arg g "$G6_GROUP" '[.events[] | select(.details.group == $g) | .kind] as $k
    | ($k | index("joined")) != null and ($k | index("assigned")) != null and ($k | index("processed")) != null
    and ($k | index("crashed")) != null
    and any(.events[]; .kind == "lab-action" and .details.target == "lab/lab-consumer/1" and .details.spec.state == "crashed")
    and any(.groups[]; .group == $g and (.instances | length) == 2)' <<<"$t" >/dev/null
}
evidence_view() {
  local e
  e="$(api viewer "/lab/evidence?group=$G6_GROUP")" || return 1
  printf '    %s\n' "$(jq -c '.evidence | {topic, covered, duplicates, gaps, moved}' <<<"$e")" >&2
  jq -e '.complete and .evidence.gaps == 0 and .evidence.covered == 20000 and (.evidence.partitions | length) == 6' <<<"$e" >/dev/null
}
g6_reset() { # what G6.sh does without --keep: -0 and -1 back to the shared spec (the topic goes in the cleanup below)
  local i
  sends admin 200 DELETE "$LABC/instances/0" '{}' '.reset' && sends admin 200 DELETE "$LABC/instances/1" '{}' '.reset' \
    || return 1
  for i in {1..15}; do labc_idle 2>/dev/null && return 0; sleep 2; done
  return 1
}
brokers_view() {
  local b
  b="$(api viewer /lab/brokers)" || return 1
  printf '    %s\n' "$(jq -c '.ex11 | {topics, partitions, brokers, under_replicated: (.under_replicated | length)}' <<<"$b")" >&2
  jq -e '(.cluster.brokers | length) == 3 and (.ex11.brokers | length) == 3 and .ex11.partitions > 0
    and (.ex11.under_replicated | length) == 0 and (.ex11.offline | length) == 0
    and ([.ex11.brokers[].leaders] | add) == .ex11.partitions' <<<"$b" >/dev/null
}
labc_audited() {
  local a
  a="$(api viewer "/topics/$AUDIT/messages?partition=0&offset=$LABC_OFF0&limit=500&filter=lab/")" || return 1
  printf '    %s\n' "$(jq -c '[.records[].value.data | select(.target | startswith("lab/lab-consumer") or startswith("lab/market-sim/run"))
    | "\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg viewer "$(console_user viewer)" '[.records[].value.data] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null)
    and any($r[]; .target == "lab/lab-consumer/1" and .action == "lab-update" and .result == "ok" and .after.spec.state == "crashed")
    and any($r[]; .target == "lab/lab-consumer/0" and .action == "lab-reset" and .result == "ok")
    and any($r[]; .target == "lab/lab-consumer/0" and .result == "denied" and .username == $viewer)
    and any($r[]; (.target | startswith("lab/market-sim/run/g6-")) and .action == "lab-run" and .result == "ok")
    and any($r[]; .target == "lab/market-sim/run/verify-missing" and .result == "error")' <<<"$a" >/dev/null
}

check "viewer: the Lab shows 8 lab consumers, each stopped and in sync" labc_idle
check "the BFF refuses a viewer, instance 8, a group outside ex11.lab-consumer. and a run into a missing topic" labc_refusals
check "G6 (stop, 20,000 events): -1's 3 partitions move to -0 and back, about 0 duplicates, no gap" g6 stop
check "G6 (a static member crashes and returns within the session timeout): no move, duplicates within one auto-commit interval, no gap" \
  g6 static --keep
check "viewer: the group's timeline (joined, assigned, processed, crashed) with the Lab's actions marked" timeline_view
check "viewer: the group's evidence: 20,000 offsets on 6 partitions, no gap" evidence_view
check "admin: lab-consumer-0 and -1 reset to the shared spec" g6_reset
check "viewer: the brokers panel: 3 brokers, every ex11 partition led and fully replicated" brokers_view
check "viewer: the 8 lab consumers are stopped again" labc_idle
check "every lab-consumer and run change is in $AUDIT (ok, denied, error)" labc_audited

ex_log "Console (K.5a): the Spark bars stream (Iceberg, Kafka, checkpoints)"
SPARK_OFF0="$(audit_end)"
SP=/lab/spark-bars
B=ex11.markets.bars.1m.v1
spk() { api viewer /lab '.components[] | select(.name == "spark-bars")'; }
spark_until() { # <seconds> <jq predicate on spk>: poll the bars stream's Lab view
  local deadline=$((SECONDS + $1)) m="" line
  line='{generation, sp: .spark | {state, generation, in_sync, attempt, driver: .driver.name,
    q: [.progress.queries[]? | {name, batches, input_rows, max_batch_rows, rows_dropped_by_watermark}]}}'
  while (( SECONDS < deadline )); do
    m="$(spk 2>/dev/null)" && jq -e "$2" <<<"$m" >/dev/null && {
      printf '    %s\n' "$(jq -c "$line" <<<"$m" | head -c 700)" >&2
      return 0
    }
    sleep 5
  done
  printf '    not reached in %ss: %s\n' "$1" "$(jq -c "$line" <<<"$m" 2>/dev/null | head -c 700)" >&2
  return 1
}
spark_table() { api viewer /lab/spark-bars/table; }
table_line() { jq -c '{rows, keys, duplicates, latest_window_end, missing: [.dates[] | "\(.sim_date):\(.missing_minutes)"], snapshot_count}' <<<"$1"; }
table_until() { # <seconds> <jq predicate on the driver's table check>
  local deadline=$((SECONDS + $1)) t=""
  while (( SECONDS < deadline )); do
    t="$(spark_table 2>/dev/null)" && jq -e "$2" <<<"$t" >/dev/null && { printf '    %s\n' "$(table_line "$t")" >&2; return 0; }
    sleep 10
  done
  printf '    not reached in %ss: %s\n' "$1" "$(table_line "$t" 2>/dev/null)" >&2
  return 1
}
missing_now() { spark_table | jq '[.dates[].missing_minutes] | add // 0'; }
SPARK_UP='.spark.state == "RunningHealthy" and .spark.in_sync and (.spark.progress.queries.bars_1m.batches // 0) >= 2
  and (.spark.progress.queries.bars_kafka.batches // 0) >= 1'
polaris_present() { # namespace, 2 principals, 2 catalog roles, 2 principal roles; 2 realm roles
  local out
  out="$(ex_polaris_leftovers "$ICEBERG_NAMESPACE" "${POLARIS_GRANTS[@]}")"
  printf '    %s\n' "${out//$'\n'/$'\n'    }" >&2
  [[ "$(grep -c '^polaris ' <<<"$out")" == 7 && "$(grep -c '^keycloak realm role ' <<<"$out")" == 2 ]]
}
spark_refusals() { # a viewer can't start it; nothing to stop; a new checkpoint needs the confirmation
  sends viewer 403 POST "$SP/start" '{}' '.error | contains("kafka-admin")' \
    && sends admin 400 POST "$SP/stop" '{}' '.error | contains("confirm")' \
    && sends admin 404 POST "$SP/stop" '{"confirm":"spark-bars"}' \
    && sends admin 400 PATCH "$SP" '{"spec":{"checkpoint":"verify"}}' '.error | contains("checkpoint")' \
    && sends admin 400 PATCH "$SP" '{"spec":{"checkpoint":"../x"}}' '.error | contains("control.v1")'
}
spark_starts() { # from the Git defaults: checkpoint main, earliest, 20,000 per trigger
  sends admin 200 POST "$SP/start" '{}' '.args | index("--checkpoint") != null' \
    && sends admin 409 POST "$SP/start" '{}' \
    && spark_until 600 "$SPARK_UP"
}
bars_in_iceberg() { table_until 420 '.rows > 0 and .duplicates == 0'; }
bars_on_kafka() {
  local deadline=$((SECONDS + 300)) n=0
  while (( SECONDS < deadline )); do
    n="$(api viewer "/topics/$B" '[.partitions[].log_end_offset] | add' 2>/dev/null || echo 0)"
    (( n > 0 )) && break
    sleep 10
  done
  printf '    %s: %s records\n' "$B" "$n" >&2
  (( n > 0 )) && quiet_lab lab validate --topic "$B" --schema bar-1m.v1
}
iceberg_view() { # Polaris, as the BFF's reader principal: the table with identity(sim_date) and streaming snapshots
  local v
  v="$(api viewer /lake/iceberg)" || return 1
  printf '    %s\n' "$(jq -c '{exists, principal, tables: [.tables[] | {name, snapshot_count, partitioning}]}' <<<"$v" | head -c 600)" >&2
  jq -e '.exists and any(.tables[]; .name == "bars_1m" and .snapshot_count > 0
    and any(.partitioning[]; .transform == "identity" and .name == "sim_date")
    and any(.snapshots[]; .summary["spark.sql.streaming.queryId"] != null))' <<<"$v" >/dev/null
}
spark_driver_killed() { # a crash of the driver pod: the operator restarts the application from its checkpoints
  local m driver attempt rows
  m="$(spk)" || return 1
  driver="$(jq -r .spark.driver.name <<<"$m")" attempt="$(jq -r '.spark.attempt.id // 0' <<<"$m")"
  rows="$(spark_table | jq .rows)" || return 1
  printf '    killing %s (attempt %s, %s rows)\n' "$driver" "$attempt" "$rows" >&2
  ex11_kill_pod "$driver" || return 1
  spark_until 600 "$SPARK_UP and .spark.driver.name != \"$driver\"" \
    && table_until 300 ".rows > $rows and .duplicates == 0"
}
spark_restarts_with_checkpoint() { # Restart now: the same checkpoint, no duplicate rows
  local rows
  rows="$(spark_table | jq .rows)" || return 1
  sends admin 400 POST "$SP/restart" '{}' '.error | contains("confirm")' \
    && sends admin 200 POST "$SP/restart" '{"confirm":"spark-bars"}' '.knobs.checkpoint == "main"' \
    && spark_until 600 "$SPARK_UP" \
    && table_until 300 ".rows > $rows and .duplicates == 0"
}
spark_latest_leaves_a_gap() { # a new checkpoint from latest after 60 s down: minutes without a bar, no duplicates
  local before
  before="$(missing_now)" || return 1
  sends admin 200 PATCH "$SP" '{"spec":{"checkpoint":"r2-latest-'"$RUN"'","starting_offsets":"latest"},"confirm":"spark-bars"}' \
      '.disruptive == ["checkpoint"]' \
    && spark_until 30 '(.spark.in_sync | not)' \
    && sends admin 200 POST "$SP/stop" '{"confirm":"spark-bars"}' '.stopped' \
    && spark_until 120 '(.spark.running | not)' \
    && { printf '    down for 60 s (minutes without a bar before: %s)\n' "$before" >&2; sleep 60; } \
    && sends admin 200 POST "$SP/start" '{}' '.knobs.starting_offsets == "latest"' \
    && spark_until 600 "$SPARK_UP" \
    && table_until 420 "([.dates[].missing_minutes] | add) > $before and .duplicates == 0"
}
spark_earliest_duplicates_in_bounded_batches() { # a new checkpoint from earliest, at most 500 records per micro-batch
  sends admin 200 PATCH "$SP" '{"spec":{"checkpoint":"r2-earliest-'"$RUN"'","starting_offsets":"earliest","max_offsets_per_trigger":500,"trigger_s":5},"confirm":"spark-bars"}' \
    && sends admin 200 POST "$SP/restart" '{"confirm":"spark-bars"}' '.knobs.max_offsets_per_trigger == 500' \
    && spark_until 600 "$SPARK_UP"' and .spark.progress.queries.bars_1m.batches >= 4
      and .spark.progress.queries.bars_1m.max_batch_rows <= 500
      and ([.spark.progress.queries.bars_1m.recent[].input_rows] | max) >= 400' \
    && table_until 420 '.duplicates > 0'
}
spark_stops() { # the spec back to the Git defaults (a new checkpoint again: confirmed), then Stop
  sends admin 200 DELETE "$SP" '{"confirm":"spark-bars"}' '.reset' \
    && sends admin 200 POST "$SP/stop" '{"confirm":"spark-bars"}' '.stopped' \
    && spark_until 180 '(.spark.running | not)' \
    && kubectl -n "$EX_NAMESPACE" wait --for=delete pod -l ex11.lab/spark=true --timeout=180s >/dev/null 2>&1
}
spark_audited() {
  local a
  a="$(api viewer "/topics/$AUDIT/messages?partition=0&offset=$SPARK_OFF0&limit=500&filter=lab/spark-bars")" || return 1
  printf '    %s\n' "$(jq -c '[.records[].value.data | "\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg viewer "$(console_user viewer)" '[.records[].value.data] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null)
    and any($r[]; .action == "lab-spark-start" and .result == "ok")
    and any($r[]; .action == "lab-spark-start" and .result == "denied" and .username == $viewer)
    and any($r[]; .action == "lab-spark-restart" and .result == "ok")
    and any($r[]; .action == "lab-spark-stop" and .result == "ok")
    and any($r[]; .action == "lab-spark-stop" and .result == "error")
    and any($r[]; .action == "lab-update" and .result == "ok" and .after.spec.checkpoint != null)' <<<"$a" >/dev/null
}

check "Polaris: namespace lakehouse.$ICEBERG_NAMESPACE, its 2 roles and principals, and the 2 polaris-* realm roles exist" polaris_present
check "viewer: the Lab shows the bars stream stopped, at the Git defaults" spark_until 30 '(.spark.running | not) and .desired.checkpoint == "main"'
check "the BFF refuses a viewer's start, a stop without the confirmation or of nothing, and a new checkpoint without the confirmation" spark_refusals
check "market-sim produces (a simulated day, not the night)" market_day
check "admin: starts the bars stream (a second start is refused, 409); both queries run" spark_starts
check "bars land in Iceberg lakehouse.$ICEBERG_NAMESPACE.bars_1m, no duplicate (security, minute)" bars_in_iceberg
check "bars land on $B and match bar-1m.v1" bars_on_kafka
check "viewer: the Lake page reads bars_1m from Polaris (identity(sim_date), snapshots with the streaming query id)" iceberg_view
check "a killed driver comes back and resumes from its S3 checkpoint: more rows, no duplicates (S3)" spark_driver_killed
check "admin: a restart with its checkpoint (typed confirmation) adds rows and no duplicates (R2)" spark_restarts_with_checkpoint
check "market-sim produces (a simulated day, not the night)" market_day
check "admin: a new checkpoint from latest after 60 s down leaves minutes without a bar, no duplicates (R2)" spark_latest_leaves_a_gap
check "admin: a new checkpoint from earliest duplicates bars, in micro-batches of at most 500 records (R2, B5)" \
  spark_earliest_duplicates_in_bounded_batches
check "admin: the spec back to the Git defaults, then Stop: no SparkApplication, no Spark pod" spark_stops
check "every Spark action of this run is in $AUDIT (ok, denied, error)" spark_audited

ex_log "Console (K.5b): the spread, and batch against stream (S1)"
REC_OFF0="$(audit_end)"
RP=/lab/spark-reconcile
CP="s1-$RUN"
rec() { api viewer "$RP" "$@"; } # [jq filter]
rec_view() { # the lake's dates and the checkpoints with a ledger (K.5a's runs wrote theirs)
  rec '.dates != [] and (.checkpoints | index("main")) and .max_concurrent == 1 and .active == [] and .default_checkpoint == "main"' >/dev/null
}
rec_refusals() { # a viewer; a bad date; a date the lake hasn't; a checkpoint the stream never ran with
  sends viewer 403 POST "$RP" '{"sim_date":"2026-01-05"}' '.error | contains("kafka-admin")' \
    && sends admin 400 POST "$RP" '{"sim_date":"2026-1-5"}' '.error | contains("YYYY-MM-DD")' \
    && sends admin 404 POST "$RP" '{"sim_date":"1999-01-04"}' '.error | contains("no trades")' \
    && sends admin 404 POST "$RP" '{"sim_date":"'"$(rec '.dates[0]')"'","checkpoint":"never-ran"}' '.error | contains("never-ran")' \
    && sends admin 404 DELETE "$RP/19990104-000000" '{}'
}
SPARK_CAUGHT_UP="$SPARK_UP"' and .spark.progress.ledger_error == null
  and .spark.progress.queries.bars_1m.last.input_rows < 5000 and (.spark.progress.queries.spread.batches // 0) >= 2
  and .spark.progress.queries.spread.last.input_rows < 20000'
s1_replay() { # a new checkpoint from earliest: every retained trade and quote again
  sends admin 200 PATCH "$SP" '{"spec":{"checkpoint":"'"$CP"'"},"confirm":"spark-bars"}' '.disruptive == ["checkpoint"]' \
    && sends admin 200 POST "$SP/start" '{}' '.knobs.checkpoint == "'"$CP"'" and .knobs.spread and .knobs.starting_offsets == "earliest"' \
    && spark_until 900 "$SPARK_CAUGHT_UP"
}
spreads_right() { # a row per trade of the bars' closed minutes; the quote never after its trade, at most 120 s before
  local deadline=$((SECONDS + 420)) c=""
  while (( SECONDS < deadline )); do
    c="$(api viewer "$SP/spreads" 2>/dev/null)" && jq -e '.checkpoint == "'"$CP"'" and .compared_trades > 0
      and .compared_trades == .trades_in_bars and .duplicates == 0 and .quote_after_trade == 0
      and .max_quote_age_ms <= 120000 and .with_quote > 0.9 * .trades and .median_effective_spread_bps > 0' <<<"$c" >/dev/null \
      && { printf '    %s\n' "$(jq -c 'del(.table)' <<<"$c")" >&2; return 0; }
    sleep 10
  done
  printf '    not reached in 420 s: %s\n' "$(jq -c . <<<"$c" 2>/dev/null)" >&2
  return 1
}
one_at_a_time() { # no reconcile run next to the stream
  sends admin 409 POST "$RP" '{"sim_date":"'"$(rec '.dates[0]')"'"}' '.error | contains("ex11-bars-stream") and contains("max_concurrent")'
}
s1_stops() {
  sends admin 200 POST "$SP/stop" '{"confirm":"spark-bars"}' '.stopped' && spark_until 180 '(.spark.running | not)'
}
reconciles() { # <sim_date> <jq predicate on the report>: one run for checkpoint $CP, and its report
  local id deadline=$((SECONDS + 900)) v r=""
  sends admin 200 POST "$RP" '{"sim_date":"'"$1"'","checkpoint":"'"$CP"'"}' '.checkpoint == "'"$CP"'"' || return 1
  id="$(jq -r .run_id "$JAR_DIR/send")"
  sends admin 409 POST "$SP/start" '{}' '.error | contains("ex11-reconcile-")' || return 1
  while (( SECONDS < deadline )); do
    if v="$(rec 2>/dev/null)"; then
      r="$(jq -c --arg id "$id" '.reports[] | select(.run_id == $id)' <<<"$v")"
      [[ -n "$r" ]] && jq -e --arg id "$id" 'any(.runs[]; .run_id == $id and .over and (.failed | not))' <<<"$v" >/dev/null && break
      jq -e --arg id "$id" 'any(.runs[]; .run_id == $id and .failed)' <<<"$v" >/dev/null && break
    fi
    sleep 10
  done
  printf '    run %s: %s\n' "$id" "$(jq -c '{verdict, error, bars, trades, dropped, input, scope}' <<<"${r:-null}" | head -c 1100)" >&2
  [[ -n "$r" ]] && jq -e "$2" <<<"$r" >/dev/null
}
batch_equals_stream() { # a replayed window without late events
  reconciles "$(rec '.dates[0]')" '.verdict == "equal" and .bars.compared > 0 and .bars.equal == .bars.compared
    and .trades.difference == 0 and .dropped.dropped_by_watermark == 0'
}
late_trades_dropped() { # the same checkpoint again, with 10% of the events up to 600 s late; then 90 s without
  sends admin 200 POST "$SP/start" '{}' '.knobs.checkpoint == "'"$CP"'"' \
    && spark_until 900 "$SPARK_CAUGHT_UP" \
    && sends admin 200 PATCH "$LAB_PATH" '{"spec":{"late_pct":10,"late_max_s":600}}' '.disruptive == []' \
    && spark_until 900 '.spark.progress.queries.bars_1m.rows_dropped_by_watermark >= 50' || return 1
  S1_DATE="$(spk | jq -r '.spark.progress.queries.bars_1m.last.watermark[:10]')"
  printf '    late trades on %s\n' "$S1_DATE" >&2
  sends admin 200 PATCH "$LAB_PATH" '{"spec":{"late_pct":null,"late_max_s":null}}' && sleep 90
}
difference_is_the_drops() { # S1: batch - stream = Spark's numRowsDroppedByWatermark, bar by bar
  reconciles "$S1_DATE" '.verdict == "explained" and .bars.explained > 0 and .bars.unexplained == 0
    and .dropped.batches_that_disagree == [] and .dropped.dropped_by_watermark > 0 and .trades.difference > 0
    and .trades.difference == (.dropped | .dropped_by_watermark - .in_open_minutes - .other_dates - .late_duplicates)'
}
k5b_tables() { # the spreads and the batch job's bars, next to bars_1m
  api viewer /lake/iceberg '[.tables[].name] | contains(["bars_1m", "bars_1m_batch", "trade_spreads"])' >/dev/null
}
s1_resets() { # the bars stream and the sink back to the Git defaults
  sends admin 200 DELETE "$SP" '{"confirm":"spark-bars"}' '.reset' \
    && sends admin 200 DELETE "$SINK_PATH" '{"confirm":"lake-sink"}' '.reset' || return 1
  [[ -z "$(kubectl -n "$EX_NAMESPACE" get pod -l ex11.lab/spark=true -o name)" ]] \
    || kubectl -n "$EX_NAMESPACE" wait --for=delete pod -l ex11.lab/spark=true --timeout=180s >/dev/null 2>&1
}
rec_audited() {
  local a
  a="$(api viewer "/topics/$AUDIT/messages?partition=0&offset=$REC_OFF0&limit=500&filter=lab/spark-reconcile")" || return 1
  printf '    %s\n' "$(jq -c '[.records[].value.data | "\(.action):\(.result)"] | group_by(.) | map("\(.[0])×\(length)") | join(" ")' <<<"$a")" >&2
  jq -e --arg viewer "$(console_user viewer)" '[.records[].value.data] as $r
    | all(.records[]; .schema == "audit.v1" and .schema_error == null)
    and ([$r[] | select(.action == "lab-spark-reconcile" and .result == "ok" and .after.run_id != null)] | length) >= 2
    and any($r[]; .action == "lab-spark-reconcile" and .result == "denied" and .username == $viewer)
    and any($r[]; .action == "lab-spark-reconcile" and .result == "error")' <<<"$a" >/dev/null
}
S1_DATE=""
check "viewer: the reconcile panel lists the lake's dates and the stream's checkpoints" rec_view
check "the BFF refuses a viewer's run, a bad date, a date without trades and an unknown checkpoint" rec_refusals
check "admin: lake-sink closes a batch every 20 s of record time (the lake follows the stream)" sink_fast_batches
check "market-sim produces (a simulated day, not the night)" market_day
check "admin: a new checkpoint replays the topics from earliest: bars and spreads catch up" s1_replay
check "every trade has its spread row: the latest quote at or before it, within 120 s (over 90% have one)" spreads_right
check "a reconcile run is refused while the stream runs (409, spark.max_concurrent)" one_at_a_time
check "admin: the bars stream stops" s1_stops
check "a replayed window without late events: the batch job's bars equal the stream's" batch_equals_stream
check "market-sim produces (a simulated day, not the night)" market_day
check "admin: with 10% late events the stream drops trades behind its watermark" late_trades_dropped
check "admin: the bars stream stops again" s1_stops
check "with late events, batch - stream is exactly Spark's numRowsDroppedByWatermark, every bar explained (S1)" difference_is_the_drops
check "viewer: Polaris has trade_spreads and bars_1m_batch" k5b_tables
check "admin: the stream's and the sink's specs back to the Git defaults; no Spark pod" s1_resets
check "every reconcile action of this run is in $AUDIT (ok, denied, error)" rec_audited

ex_log "Console negative checks"
check "nobody ($(console_user nobody), no Kafka role) is refused by oauth2-proxy (403)" signs_in nobody 403
check "viewer: messages of a non-ex11 topic (app-events) are not found (404)" api_status viewer /topics/app-events/messages 404
check "viewer: a group outside ex11 is not found (404)" api_status viewer /groups/app-events-consumers 404
check "viewer: an offset without a partition is refused (400)" api_status viewer "/topics/$T/messages?offset=5" 400
if bff_port_forward; then
  check "the BFF refuses a request without a token (401)" bff_status 401
  check "the BFF refuses a malformed token (401)" bff_status 401 -H "X-Forwarded-Access-Token: not.a.token"
  check "the BFF refuses a token issued to another client, $(client_id console-bff) (401)" bff_refuses_foreign_token
  BFF_PATH="/api/tail/$T?seconds=1" check "the BFF refuses a live tail without a token (401)" bff_status 401
else
  printf '  FAIL %s\n' "port-forward to svc/kafka-console" >&2; failures=$((failures + 1))
fi

check "the experiments that stop shared brokers (D1 D2 O1 O2 O4) refuse to run without EX11_DISRUPTIVE=1 (K.6b)" broker_experiments_refuse

ex_log "The verification groups"
check "both group readers ran to the end and left their groups" groups_finished
check "the verification groups are deleted (as $(client_id console-bff))" \
  quiet_lab console-bff cleanup --groups ex11.lab.verify. --topics ex11.scratch.verify.
check "the G6 groups are deleted (as $(client_id console-bff))" \
  quiet_lab console-bff cleanup --groups ex11.lab-consumer.g6- --topics ex11.scratch.g6-

if (( failures )); then
  kubectl -n "$EX_NAMESPACE" get pods -o custom-columns='POD:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount,LAST:.status.containerStatuses[0].lastState.terminated.reason,STARTED:.status.startTime' >&2 || true
  ex_die "$failures check(s) failed."
fi
ex_log "All checks passed."
