#!/usr/bin/env bash
# O1: a broker is down for maintenance: the ISR shrinks, and grows back.
#
# One broker is stopped cleanly and kept down (its node is cordoned, so its pod stays
# Pending) while a producer goes on writing with acks=all. Every second or two the brokers'
# own metrics are read: under-replicated partitions, leaders, partitions below
# min.insync.replicas.
#
# STOPS A BROKER OF THE SHARED CLUSTER: needs EX11_DISRUPTIVE=1.
#
# Usage: EX11_DISRUPTIVE=1 experiments/O1.sh [--pace 500] [--down-s 45] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"
PACE=500 DOWN_S=45
xp_options "PACE DOWN_S" "$@"
xp_disruptive

xp_begin O1 "a broker down for maintenance"
xp_book "ch. 6 (replication, in-sync replicas), ch. 13 (under-replicated partitions)"
xp_predict "With RF 3 on three brokers every partition has a replica on the broker that stops, so every partition becomes under-replicated: the two others report exactly as many under-replicated partitions as they lead. Nothing is offline and nothing is below min.insync.replicas (2), so acks=all writes go on. When the broker is back, it fetches what it missed and joins the ISRs again; the count falls to 0. It then leads nothing: leadership doesn't come back by itself with the replicas."
xp_param "Fault" "one broker (not the active controller) stopped with SIGTERM and kept down for $DOWN_S s"
xp_param "Producer" "$PACE events/s, idempotent, acks=all, into 3 partitions (RF 3, min.insync.replicas 2)"

xp_brokers_begin
xp_topic "" 3 4; TOPIC="$XP_TOPIC"
victim="$(xp_victim "$TOPIC")" || ex_die "every leader is the controller too: run it again."
xp_value victim "$victim"
xp_value before "$(xp_brokers)"
COUNT=$((PACE * (DOWN_S + 75)))

xp_clock
xp_brokers_sample "$XP_BASE.csv"
xp_step "Produce $PACE/s into $TOPIC"
xp_publish_start "" "$TOPIC" "$COUNT" "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":20}"
sleep 12
down="$(xp_t)"
xp_mark "O1 broker $victim down"
xp_step "Stop broker $victim and keep it down"
xp_broker_down "$victim" || ex_die "stopping broker $victim failed."
sleep "$DOWN_S"
xp_value during "$(xp_brokers)"
xp_value isr_during "$(xp_leaders "$TOPIC")"
up="$(xp_t)"
xp_mark "O1 broker $victim up"
xp_step "Let it start again"
xp_broker_up "$victim" || ex_die "uncordoning failed."
xp_brokers_until 300 "$XP_BK_WHOLE" || ex_die "broker $victim didn't get back in sync."
xp_value after "$(xp_brokers)"
xp_step "Every replica is in sync again"
state="$(xp_run_wait "$XP_SLUG" 300)" || ex_die "the run didn't finish."
xp_brokers_sample_stop
xp_step "Everything is produced"
xp_value run "$(jq -c '{delivered, producer: (.producer | {disconnects, waited_ms_max: (.queue_ms_max | round)})}' <<<"$state")"
xp_value audit "$(xp_audit "$TOPIC" | jq -c '{distinct, duplicates, missing}')"
xp_value isr_after "$(xp_leaders "$TOPIC")"
xp_value curve "$(xp_brokers_series "$XP_BASE.csv" under_replicated | jq -c --argjson down "$down" --argjson up "$up" '
  {down_s: $down, up_s: $up, series: ., back_in_sync_s: ([to_entries[].value[] | select(.[1] > 0) | .[0]] | max)} | .recovery_s = ((.back_in_sync_s - $up) * 10 | round / 10)')"

{
  echo "| Broker | Leads: before / down / back | Under-replicated: before / down / back | Under-replicated over time |"
  echo "|---|---|---|---|"
  for b in "${XP_BK_IDS[@]}"; do
    curve="$(xp_jq "[.curve.series[\"$b\"][]? | .[1] | tostring] | join(\" \")")"
    xp_jq ". as \$e | def f(\$w; \$k): (\$e[\$w][] | select(.id == $b) | .[\$k] // \"–\");
      \"| $b | \(f(\"before\"; \"leaders\")) / \(f(\"during\"; \"leaders\")) / \(f(\"after\"; \"leaders\")) | \(f(\"before\"; \"under_replicated\")) / \(f(\"during\"; \"under_replicated\")) / \(f(\"after\"; \"under_replicated\")) | \`$(xp_sparkline "$curve")\` |\""
  done
  echo
  xp_jq '"Broker \(.victim) was let go at t = \(.curve.down_s) s and allowed back at t = \(.curve.up_s) s; the last under-replicated partition was gone \(.curve.recovery_s) s later (its start included)."'
} | xp_observe

xp_check "before: nothing is under-replicated" '.before | all(.under_replicated == 0)' '.before | map(.under_replicated)'
xp_check "down: every partition is under-replicated: each survivor reports as many as it leads" \
  '. as $e | .during | map(select(.id != $e.victim)) | length == 2 and all(.up and .under_replicated == .leaders and .leaders > 0)' '.during | map({id, leaders, under_replicated})'
xp_check "down: the topic's ISR is the two others" '. as $e | .isr_during | all(.isr | length == 2 and (index($e.victim) | not))' '.isr_during | map({partition, isr})'
xp_check "down: nothing is offline or below min.insync.replicas" \
  '. as $e | .during | map(select(.id != $e.victim)) | all(.offline_partitions == 0 and .under_min_isr == 0)' '.during | map({id, offline_partitions, under_min_isr})'
xp_check "the producer goes on: nothing lost, nothing twice" ".audit.distinct == $COUNT and .audit.missing == 0 and .audit.duplicates == 0" '.audit'
xp_check "back: every replica is in sync again" '(.after | all(.under_replicated == 0)) and (.isr_after | all(.isr | length == 3))' '.isr_after | map({partition, isr})'
xp_check "back: it leads far fewer partitions than before; the replicas return, the leadership doesn't" \
  '. as $e | ([.before[] | select(.id == $e.victim) | .leaders][0]) as $b | ([.after[] | select(.id == $e.victim) | .leaders][0]) as $a | $a < $b / 2' \
  '. as $e | "\([.before[] | select(.id == $e.victim) | .leaders][0]) before, \([.after[] | select(.id == $e.victim) | .leaders][0]) after"'
xp_brokers_recovered

xp_why "The ISR shrank within a second here. How long would it have taken if the broker had crashed, or if it had only been slow (replica.lag.time.max.ms)? What would a second stopped broker have changed for the producer?"
xp_takeaway "under-replicated partitions > 0 is the one broker alert to have: it means a broker is missing or can't keep up. During planned maintenance it is expected, so wait for it to return to 0 before you stop the next broker; that is what the Strimzi operator does in a rolling update."
xp_finish
