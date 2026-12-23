#!/usr/bin/env bash
# O2: leadership after a restart, and what Cruise Control adds.
#
# 1. A broker restarts cleanly. It comes back with all its replicas and hardly any leadership.
# 2. A preferred-leader election gives it back.
# 3. A busy topic whose leaders sit 8-2-2 on the brokers, and an idle one with 0-6-6:
#    everybody leads 8 partitions, one broker does two thirds of the work, and an
#    election finds nothing to do. Cruise Control (switched on for this) measures the
#    load and moves leaders.
#
# STOPS BROKERS OF THE SHARED CLUSTER: needs EX11_DISRUPTIVE=1. Switching Cruise
# Control on and off again rolls all three brokers each time: about 10-15 minutes in all.
#
# Usage: EX11_DISRUPTIVE=1 experiments/O2.sh [--pace 1200] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"
PACE=1200
xp_options "PACE" "$@"
xp_disruptive

xp_begin O2 "leader balance: preferred leaders and Cruise Control"
xp_book "ch. 6 (preferred leaders), ch. 12 (preferred replica election, moving partitions)"
xp_predict "The first replica of a partition is its preferred leader, and Kafka spreads those evenly. A restarted broker is only a follower until an election looks at the preferred leaders again: by hand, or by the controller every 5 minutes. That election only restores what the replica lists say. If they give one broker eight partitions of a busy topic and the others the idle ones, every count is even, nothing is out of place, and one broker does most of the work. Cruise Control measures the load, moves some of the eight leaderships, and makes the new leaders the preferred ones. No data moves: with RF 3 on three brokers everybody has it already."
xp_param "Restart" "one broker (not the active controller), SIGTERM"
xp_param "Load" "$PACE events/s, no keys, into a topic with 12 partitions whose preferred leaders are 8-2-2; an idle topic with 12 partitions and 0-6-6"
xp_param "Rebalance" "\`KafkaRebalance\`, goal LeaderBytesInDistributionGoal, only topics ex11.scratch.*"

cruise() { "$(ex_platform_script scripts/kafka/cruise-control.sh)" "$@"; }
REBALANCE="$EX_APP-o2"
rebalance_state() { # its state (the one condition that isn't a warning)
  bk get kafkarebalance "$REBALANCE" -o json | jq -r '[.status.conditions[]? | select(.type != "Warning" and .status == "True") | .type] | first // "New"'
}
rebalance_until() { # <seconds> <state>
  local deadline=$((SECONDS + $1)) state=""
  while (( SECONDS < deadline )); do
    state="$(rebalance_state 2>/dev/null)" || state=""
    [[ "$state" == "$2" ]] && return 0
    [[ "$state" != NotReady ]] || break
    sleep 5
  done
  printf '    KafkaRebalance: %s, not %s: %s\n' "${state:-unknown}" "$2" "$(bk get kafkarebalance "$REBALANCE" -o json | jq -c '[.status.conditions[]? | {type, reason, message}]')" >&2
  return 1
}
load_by_leader() { # who leads how much: what arrives in the busy topic within a minute, and the partitions of both
  local a b c
  a="$(xp_leaders "$BUSY")" && sleep 60 && # shorter, and the random batches move a share by several percent
    b="$(xp_leaders "$BUSY")" && c="$(xp_leaders "$IDLE")" || return 1
  jq -cn --argjson a "$a" --argjson b "$b" --argjson c "$c" '[$b[] | . as $x | {partition, leader, n: (.end - ([$a[] | select(.partition == $x.partition) | .end] | first))}] as $p
    | ($p | map(.n) | add) as $all | {partitions: ($p | map({partition, leader})),
       by_broker: [(0, 1, 2) as $i | {broker: $i, leads: ([($p + $c)[] | select(.leader == $i)] | length),
         share: (([$p[] | select(.leader == $i) | .n] | add // 0) / $all * 1000 | round / 1000)}]}'
}
LOAD_RUNS=0
stop_load() { # once
  (( LOAD_RUNS )) || return 0
  xp_send DELETE "/lab/runs/$XP_SLUG" '{}' && LOAD_RUNS=0
}
topic_with_leaders() { # <topic> <partitions led by broker 0> <by 1> <by 2>: a partition's first replica is its preferred leader
  local all="" b n
  for b in 0 1 2; do
    for (( n = 0; n < ${@:b + 2:1}; n++ )); do all+=",$b:$(( (b + 1 + n % 2) % 3 )):$(( (b + 2 - n % 2) % 3 ))"; done
  done
  xp_kafka kafka-topics --create --topic "$1" --replica-assignment "${all#,}" --config retention.bytes=1048576 --config segment.bytes=1048576 >/dev/null \
    || ex_die "creating $1 failed."
  (( XP_KEEP )) || xp_defer xp_topic_delete "$1"
}

xp_brokers_begin
xp_leader_election >/dev/null || ex_die "electing the preferred leaders failed."
xp_brokers_until 60 "$XP_BK_WHOLE and all(.[]; .not_preferred == 0)" || ex_die "the leaders aren't the preferred ones."
victim="$(xp_brokers | jq '[.[] | select(.controller != 1) | .id] | first')"
xp_value victim "$victim"

xp_clock
xp_value even "$(xp_brokers)"
process="$(xp_broker_process "$victim")"
xp_step "Restart broker $victim"
xp_broker_stop "$victim" || ex_die "stopping broker $victim failed."
xp_broker_ready "$victim" 240 "$process" && xp_brokers_until 240 "$XP_BK_WHOLE" || ex_die "broker $victim didn't get back in sync."
xp_value restarted "$(xp_brokers)"
xp_step "Elect the preferred leaders"
xp_leader_election >/dev/null || ex_die "the election failed."
xp_brokers_until 60 "$XP_BK_WHOLE and all(.[]; .not_preferred == 0)" || true
xp_value elected "$(xp_brokers)"

BUSY="ex11.scratch.$XP_SLUG-busy" IDLE="ex11.scratch.$XP_SLUG-idle"
topic_with_leaders "$BUSY" 8 2 2
topic_with_leaders "$IDLE" 0 6 6
xp_step "Switch Cruise Control on (rolls the brokers)"
xp_defer cruise off --yes
xp_defer bk delete kafkarebalance "$REBALANCE" --ignore-not-found
cruise on --yes || ex_die "Cruise Control didn't come up."
xp_brokers_until 120 "$XP_BK_WHOLE" && xp_leader_election >/dev/null || ex_die "the election after the roll failed."
xp_brokers_until 60 "$XP_BK_WHOLE and all(.[]; .not_preferred == 0)" || ex_die "the leaders aren't the preferred ones."
xp_step "Preferred leaders again; $PACE events/s into $BUSY"
xp_publish_start "" "$BUSY" $((PACE * 1500)) "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":50,\"key_mode\":\"none\"}"
LOAD_RUNS=1
xp_defer stop_load
sleep 240 # Cruise Control's three one-minute windows, with this load in all of them
xp_value before "$(load_by_leader)"
xp_value not_preferred "$(xp_brokers | jq '[.[] | select(.controller == 1) | .not_preferred] | first')"

xp_step "Ask Cruise Control for a proposal"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kafka.strimzi.io/v1
kind: KafkaRebalance
metadata:
  name: $REBALANCE
  namespace: $XP_BK_NS
  labels: {strimzi.io/cluster: $EX_KAFKA_CLUSTER, $EX_NAME_LABEL: "$EX_NAME"}
spec:
  goals: [LeaderBytesInDistributionGoal]
  skipHardGoalCheck: true
  # Every other topic of the cluster stays as it is.
  excludedTopics: '(?!ex11\.scratch\.).*'
EOF
rebalance_until 600 ProposalReady || ex_die "no proposal."
xp_value proposal "$(bk get kafkarebalance "$REBALANCE" -o json | jq -c '.status.optimizationResult | {numLeaderMovements, numReplicaMovements, dataToMoveMB, excluded: (.excludedTopics | length)}')"
xp_step "Approve it: $(xp_jq '.proposal | "\(.numLeaderMovements) leaderships, \(.numReplicaMovements) replicas"')"
bk annotate kafkarebalance "$REBALANCE" strimzi.io/rebalance=approve --overwrite >/dev/null
rebalance_until 600 Ready || ex_die "the rebalance didn't finish."
xp_step "Rebalanced"
xp_value after "$(load_by_leader)"
xp_leader_election >/dev/null || ex_die "the last election failed."
sleep 5
xp_value after_election "$(xp_leaders "$BUSY" | jq -c 'map({partition, leader})')"
stop_load || ex_warn "cancelling the run failed: it ends by itself."
bk delete kafkarebalance "$REBALANCE" >/dev/null
xp_step "Switch Cruise Control off (rolls the brokers)"
cruise off --yes || ex_die "Cruise Control didn't go."
xp_step "Off"

xp_jq '. as $e | def l($w; $b): $e[$w][] | select(.id == $b) | .leaders;
  "| Broker | Leads at first | After its restart | After the election |", "|---|---|---|---|",
  ((0, 1, 2) as $b | "| \($b)\(if $b == $e.victim then " (restarted)" else "" end) | \(l("even"; $b)) | \(l("restarted"; $b)) | \(l("elected"; $b)) |"),
  "", "The busy and the idle topic:", "", "| Broker | Leads of their 24 partitions | Share of the records | After Cruise Control: leads | Share of the records |", "|---|---|---|---|---|",
  ((0, 1, 2) as $b | ($e.before.by_broker[$b]) as $x | ($e.after.by_broker[$b]) as $y | "| \($b) | \($x.leads) | \($x.share * 100 | round)% | \($y.leads) | \($y.share * 100 | round)% |"),
  "", "Partitions whose leader is not the preferred one, before Cruise Control: \($e.not_preferred)."' | xp_observe

xp_check "after its restart the broker leads less than half of what it led" \
  '. as $e | def l($w): [$e[$w][] | select(.id == $e.victim) | .leaders][0]; l("restarted") < l("even") / 2' '. as $e | def l($w): [$e[$w][] | select(.id == $e.victim) | .leaders][0]; {before: l("even"), restarted: l("restarted")}'
xp_check "the election gives every partition its preferred leader again" 'all(.elected[]; .not_preferred == 0)' '.elected | map({id, leaders, not_preferred})'
xp_check "an even count isn't an even load: every broker leads 8 of the 24 partitions, one takes most of the records, and an election finds nothing to do" \
  '(.before.by_broker | all(.leads == 8)) and ([.before.by_broker[].share] | max > 0.55) and .not_preferred == 0' '{by_broker: .before.by_broker, not_preferred}'
xp_check "Cruise Control moves leaderships, no data" '.proposal | .numLeaderMovements > 0 and .numReplicaMovements == 0 and .dataToMoveMB == 0' '.proposal'
xp_check "the busiest broker is close to the average now (a move that overloads its target isn't made), and the counts differ" '([.after.by_broker[].share] | max < 0.46) and ([.after.by_broker[].leads] | max != min)' '.after.by_broker'
xp_check "it stays that way: the new leaders are the preferred ones" '(.after.partitions | map({partition, leader})) == .after_election' '.after_election'
xp_brokers_recovered

xp_why "Why does Kafka not give a returning broker its leaderships back at once? What would the automatic election have done to a cluster under load at that moment? Cruise Control knows the bytes per topic and broker, and splits them evenly over the partitions a broker leads: what would it have made of a hot key?"
xp_takeaway "after planned maintenance, elect the preferred leaders instead of waiting for the timer. It restores the plan; if the plan doesn't fit the load, use a tool that measures the load, on the topics that need it. A hot key is neither: fix it at the producer, because no rebalance splits a partition."
xp_finish
