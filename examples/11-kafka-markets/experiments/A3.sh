#!/usr/bin/env bash
# A3: three ways from Kafka into ClickHouse, under the same crashes.
#
# ch-sink, Kafka Connect and lake-sink are killed with work in flight, and each table is
# compared with the auditor. Kafka Connect runs its sink twice for this: as deployed
# (exactly once) and without `exactlyOnce`, into a table of its own. That control shows
# whether a crash left anything to repeat at all. Then the case the sink's design
# overlooks: a crash inside an INSERT, on a topic that has just gone quiet.
#
# ClickHouse's Kafka engine runs inside ClickHouse. Its part cuts one server off from the
# brokers for a minute, which stops every application's Kafka tables on that server. It
# runs only with EX11_DISRUPTIVE=1; ClickHouse itself isn't restarted.
#
# Usage: [EX11_DISRUPTIVE=1] experiments/A3.sh [--tries 8]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
TRIES=8
xp_options "TRIES" "$@"

ENGINE=trades_kafka_engine SINK=trades_consumer EXACT=trades_connect CONTROL=trades_connect_at_least_once
CONTROL_CONNECTOR=trades-at-least-once CONTROL_GROUP=ex11.connect.trades-at-least-once
DLQ=ex11.connect.dlq
CH_SERVER=clickhouse-clickhouse-0-1-0

xp_begin A3 "pipelines into ClickHouse under crashes"
kubectl -n "$EX_NAMESPACE" get kafkaconnect "$CONNECT_CLUSTER" >/dev/null 2>&1 \
  || ex_die "A3 needs ClickHouse and Kafka Connect: deploy with EX11_CONNECT=1."
xp_book "ch. 9 (Connect, choosing between Connect and a client), ch. 8 (exactly-once needs the destination's help)"
xp_predict "All consumers commit after they wrote, so a crash delivers some records again: at least once. ch-sink cuts the same batches again and names them, so ClickHouse drops the repeats; lake-sink overwrites the same objects. The Connect sink keeps the offsets of its last batch in ClickHouse Keeper and skips what is already in. Without that (the control) it writes the repeats. The Kafka engine has no names and no such state."
xp_param "Crashes" "\`kill -9\` with open batches (ch-sink, lake-sink, Connect); \`kill -9\` of Connect inside an INSERT, twice"
xp_param "Control" "connector \`$CONTROL_CONNECTOR\`: the same configuration with \`exactlyOnce: false\`"
xp_param "Kafka engine" "$([[ "${EX11_DISRUPTIVE:-}" == 1 ]] && echo "one server without the brokers for 60 s" || echo "left out (needs EX11_DISRUPTIVE=1)")"

reconcile() { # {"<table>": {state, duplicates, missing, last: {"<partition>": offset}}}
  xp_get /clickhouse/reconcile '[.paths[] | {key: .table, value: {state, duplicates, missing,
    last: ([.partitions[] | {key: (.partition | tostring), value: .last}] | from_entries)}}] | from_entries' | jq -c .
}
log_ends() { xp_get "/topics/$XP_TRADES" '[.partitions[] | {key: (.id | tostring), value: .log_end_offset}] | from_entries' | jq -c .; }
# Every listed table was compared up to the topic's end as of the call.
settle() { # <evidence key> <seconds> <table...>
  local key="$1" deadline=$((SECONDS + $2)) ends r=""; shift 2
  ends="$(log_ends)" || return 1
  while (( SECONDS < deadline )); do
    if r="$(reconcile 2>/dev/null)" && jq -e --argjson e "$ends" 'all($ARGS.positional[] as $t | .[$t];
        (.last // {}) as $l | ($l | length) == 6 and all($e | to_entries[]; $l[.key] >= .value - 1))' <<<"$r" --args "$@" >/dev/null 2>&1; then
      xp_value "$key" "$(jq -c 'map_values({duplicates, missing})' <<<"$r")"
      return 0
    fi
    sleep 5
  done
  printf '    not compared up to the topic end: %s\n' "$(jq -c 'map_values({state, duplicates, missing})' <<<"$r")" >&2
  return 1
}
dlq_end() { xp_get "/topics/$DLQ" '[.partitions[].log_end_offset] | add'; }
connector_running() { # <connector> <seconds>
  local deadline=$((SECONDS + $2))
  until xp_get /clickhouse ".connect.connectors[] | select(.name == \"$1\") | .state == \"RUNNING\" and (.tasks | length) > 0 and all(.tasks[]; .state == \"RUNNING\")" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || return 1
    sleep 3
  done
}

control_start() {
  kubectl -n "$EX_NAMESPACE" get kafkaconnector "$CONNECTOR" -o json \
    | jq --arg n "$CONTROL_CONNECTOR" --arg g "$CONTROL_GROUP" --arg t "$CONTROL" --arg l "$EX_NAME_LABEL" --arg e "$EX_NAME" '
      {apiVersion, kind, metadata: {name: $n, namespace: .metadata.namespace, labels: {"strimzi.io/cluster": .metadata.labels["strimzi.io/cluster"], ($l): $e}},
       spec: (.spec | .config += {exactlyOnce: false, "consumer.override.group.id": $g, "consumer.override.auto.offset.reset": "latest",
         topic2TableMap: "\(.config.topics)=\($t)", "transforms.origin.static.value": "connect-at-least-once"})}' \
    | kubectl apply -f - >/dev/null
}
control_stop() { kubectl -n "$EX_NAMESPACE" delete kafkaconnector "$CONTROL_CONNECTOR" --ignore-not-found --wait=true --timeout=60s >/dev/null; }
control_forget() { # its group; the cleanup waits until its consumer has left
  lab console-bff cleanup --groups "$CONTROL_GROUP" --topics ex11.scratch.a3. >/dev/null
}

# ---------------------------------------------------------------- the crashes, on a running stream

xp_market_day 900
xp_set market-sim '{"running":true}'
xp_step "Start the control connector next to the deployed one"
# Restored in the reverse order: connector, its group, then the repeated rows.
xp_defer ch_schema repair
xp_defer control_forget
xp_defer control_stop
control_start || ex_die "creating connector $CONTROL_CONNECTOR failed."
connector_running "$CONTROL_CONNECTOR" 180 || ex_die "connector $CONTROL_CONNECTOR didn't start."
sleep 30
settle before 240 "$ENGINE" "$SINK" "$EXACT" "$CONTROL" || ex_die "the tables didn't catch up with the auditor."
xp_value dlq_before "$(dlq_end)"
[[ "$(xp_jq "[.before | .$ENGINE, .$SINK, .$EXACT | .duplicates + .missing] | add")" == 0 ]] \
  || ex_die "the tables already differ from the auditor (console, ClickHouse page): $(xp_jq '.before | tojson')"
xp_clock

xp_step "Kill ch-sink, lake-sink and Connect with open batches"
for pod in ch-sink-0 lake-sink-0 "$CONNECT_POD"; do xp_kill_pod "$pod" || ex_die "killing $pod failed."; done
settle crashed 360 "$SINK" "$EXACT" "$CONTROL" || ex_die "not every path came back."

INSIDE="[]"
to_batch() { jq -c --arg b "$1" -n '$b | split(" ") | map(tonumber) | {partition: .[0], first: .[1], last: .[2], landed: (.[3] == 1)}'; }
for round in 1 2; do
  xp_step "Kill Connect inside an INSERT ($round of 2)"
  batch="$(connect_crash_inside 60)" || ex_die "no batch caught in flight."
  xp_mark "pod $CONNECT_POD killed inside an INSERT"
  INSIDE="$(jq -c --argjson b "$(to_batch "$batch")" '. + [$b]' <<<"$INSIDE")"
  settle inside 360 "$SINK" "$EXACT" "$CONTROL" || ex_die "Connect didn't come back."
done
xp_value inside_batches "$INSIDE"
xp_value coverage "$(xp_get "/lake/coverage?topic=$XP_TRADES" '{clean}' || echo '{"clean":false}')"

# ---------------------------------------------------------------- the Kafka engine

if [[ "${EX11_DISRUPTIVE:-}" == 1 ]]; then
  brokers="$(kubectl -n "$EX_KAFKA_NAMESPACE" get pods -l strimzi.io/name=kafka-kafka -o jsonpath='{.items[*].status.podIP}') $(
    kubectl -n "$EX_KAFKA_NAMESPACE" get service kafka-kafka-bootstrap -o jsonpath='{.spec.clusterIP}')"
  xp_step "Cut $CH_SERVER off from the brokers for 60 s"
  # Its reads end up in the table, but it can't commit them: the crash between the two, stretched.
  # shellcheck disable=SC2086  # a list of addresses
  CUT_NAMESPACE="$CH_NAMESPACE" CUT_SECONDS=60 ex11_cut "$CH_SERVER" $brokers || ex_die "cutting $CH_SERVER off failed."
  xp_mark "$CH_SERVER cut off from the brokers for 60 s"
  sleep 75
  settle engine 360 "$ENGINE" || ex_die "the Kafka engine didn't catch up."
fi

# ---------------------------------------------------------------- a quiet topic

xp_step "Stop the generator, and kill Connect inside its last INSERT"
QUIET='null'
DELAY="$(connect_delay 60)" && [[ -n "$DELAY" ]] || ex_die "the connector wrote no batches to time."
for (( try = 1; try <= TRIES; try++ )); do
  before="$(reconcile | jq --arg t "$EXACT" '.[$t].duplicates // 0')"
  xp_patch market-sim '{"running":false}' || ex_die "stopping market-sim failed."
  status=0
  batch="$(connect_crash 12 "$DELAY")" || status=$?
  case "$status" in
    1) echo "    try $try: no INSERT any more, the last batch was in already" >&2 ;;
    2) echo "    try $try: killed after the INSERT ($DELAY ms)" >&2; DELAY=$((DELAY * 2 / 3)) ;;
    0)
      batch="$(to_batch "$batch")"
      # Not yet moved: the new worker needs about 20 s before it commits anything.
      committed="$(xp_group "$CONNECT_GROUP" ".partitions[] | select(.partition == $(jq .partition <<<"$batch")) | .committed")"
      settle quiet 360 "$EXACT" || ex_die "Connect didn't come back."
      batch="$(jq -c --argjson b "$batch" --argjson d "$before" --argjson c "$committed" --argjson n "$try" --arg t "$EXACT" \
        '$b + {committed: $c, tries: $n, repeated: (.quiet[$t].duplicates - $d), missing: .quiet[$t].missing}' "$XP_EVIDENCE")"
      printf '    try %s: %s\n' "$try" "$batch" >&2
      jq -e '.landed' <<<"$batch" >/dev/null || DELAY=$((DELAY * 4 / 3 + 1)) ;;
  esac
  (( status != 2 )) || settle quiet 360 "$EXACT" || ex_die "Connect didn't come back."
  xp_patch market-sim '{"running":true}' || ex_die "starting market-sim failed."
  # The case in question: the rows had landed, and an earlier batch wasn't committed yet.
  if (( status == 0 )) && jq -e '.landed and .committed < .first' <<<"$batch" >/dev/null; then QUIET="$batch"; break; fi
  sleep 20
done
xp_step "The generator runs again"
xp_value quiet_batch "$QUIET"
xp_value dlq_after "$(dlq_end)"

xp_step "Remove the repeated rows"
control_stop && control_forget && ch_schema repair >&2 || ex_die "the repair failed (job log above)."
sleep 20
settle repaired 360 "$ENGINE" "$SINK" "$EXACT" || ex_die "the tables didn't catch up after the repair."

{
  xp_jq '. as $e | def d($k; $t): if $e[$k] and $e[$k][$t] then "\($e[$k][$t].duplicates - $e.before[$t].duplicates) / \($e[$k][$t].missing - $e.before[$t].missing)" else "–" end;
    "Rows written twice / missing, since the start:", "",
    "| Path | Killed with open batches | + inside an INSERT, twice | Without the brokers for 60 s |", "|---|---|---|---|",
    "| ch-sink | \(d("crashed"; "trades_consumer")) | \(d("inside"; "trades_consumer")) | – |",
    "| Kafka Connect, exactly once | \(d("crashed"; "trades_connect")) | \(d("inside"; "trades_connect")) | – |",
    "| Kafka Connect, at least once | \(d("crashed"; "trades_connect_at_least_once")) | \(d("inside"; "trades_connect_at_least_once")) | – |",
    "| Kafka engine | – | – | \(d("engine"; "trades_kafka_engine")) |", "",
    (.quiet_batch | if . == null then "No try hit the case: rows in the table, state \"before\", an earlier batch not committed." else
      "On the quiet topic the sink died with the rows of offsets \(.first)–\(.last) in the table and \"before\" in its state (partition \(.partition), committed \(.committed), try \(.tries)): \(.repeated) rows twice, \(.missing) missing." end)'
} | xp_observe

xp_check "ch-sink, killed with open batches: every record once" \
  "[.crashed, .inside | .$SINK | .duplicates, .missing] | all(. == 0)" ".inside.$SINK"
xp_check "lake-sink, the baseline without a database: no gap, no overlap" '.coverage.clean' '.coverage'
xp_check "the crashes left something to repeat: at least once, Connect wrote rows twice and lost none" \
  ".inside.$CONTROL.duplicates > .before.$CONTROL.duplicates and .inside.$CONTROL.missing == .before.$CONTROL.missing" \
  "\"\(.inside.$CONTROL.duplicates - .before.$CONTROL.duplicates) rows twice\""
xp_check "exactly once, Connect wrote every record once, also when killed inside an INSERT" \
  "[.crashed, .inside | .$EXACT | .duplicates, .missing] | all(. == 0)" "{table: .inside.$EXACT, killed_inside: .inside_batches}"
xp_check "on a quiet topic it doesn't: the batch in flight is in the table twice" \
  '.quiet_batch != null and .quiet_batch.repeated == .quiet_batch.last - .quiet_batch.first + 1' '.quiet_batch'
if [[ "${EX11_DISRUPTIVE:-}" == 1 ]]; then
  xp_check "the Kafka engine wrote rows twice and lost none" \
    ".engine.$ENGINE.duplicates > 0 and .engine.$ENGINE.missing == 0" ".engine.$ENGINE"
fi
xp_check "nothing went to the dead-letter topic" '.dlq_after == .dlq_before' '"\(.dlq_before) → \(.dlq_after)"'
xp_check "after the repair every table equals the auditor again" "[.repaired[] | .duplicates, .missing] | all(. == 0)" '.repaired'

xp_why "The sink names an INSERT after the first and last offset of the batch Kafka delivered, but repeats only the rows from its stored range. Why does that go unnoticed while records keep coming? What would ch-sink have to get wrong to fail in the same way?"
xp_takeaway "exactly-once is a property of the pair, sink and destination, in one failure at a time: test the crash you fear, with a control that shows the crash was real. Commit more often than you write, so a crash has only the batch in flight to repeat."
xp_finish
