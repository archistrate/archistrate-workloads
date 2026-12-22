#!/usr/bin/env bash
# G8: a consumer cut off the network: alive, processing, and no longer the owner.
#
# NetworkPolicy lab-isolated denies all egress of a pod labelled
# ex11.lab/isolated=true. lab-consumer-1 gets the label for a while, then loses it.
# This also verifies the lever itself (DESIGN §11.1): the policy has to stop
# connections that are already established. If it doesn't, the first check fails.
#
# Usage: experiments/G8.sh [--count 60000] [--delay-ms 2] [--session-timeout-ms 10000] [--isolated-s 40] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=60000 DELAY_MS=2 SESSION_TIMEOUT_MS=10000 ISOLATED_S=40
xp_options "COUNT DELAY_MS SESSION_TIMEOUT_MS ISOLATED_S" "$@"

xp_begin G8 "a consumer cut off the network"
xp_book "ch. 4 (heartbeats, sessions), ch. 8 (zombies and fencing)"
xp_predict "lab-consumer-1 doesn't crash: it keeps processing what it has fetched, but its heartbeats and commits go nowhere. After session.timeout.ms ($SESSION_TIMEOUT_MS ms) the coordinator gives its partitions to lab-consumer-0, which starts from the last committed offsets: what the zombie processes in the meantime is processed twice. Back on the network it finds its assignment lost and its commits refused. No gaps."
xp_param "Backlog" "$COUNT events, 6 partitions, $DELAY_MS ms per record, auto-commit every 5 s"
xp_param "Fault" "egress of lab-consumer-1 denied for $ISOLATED_S s; session.timeout.ms $SESSION_TIMEOUT_MS"

xp_idle 0 1
xp_topic "" 6 2; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

GROUP="ex11.lab-consumer.$XP_SLUG"
spec="{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,\"session_timeout_ms\":$SESSION_TIMEOUT_MS}"
xp_clock
xp_lag_start "$GROUP" "$XP_BASE.csv"
xp_step "Start lab-consumer-0 and -1"
xp_consumer 0 "$spec" && xp_consumer 1 "$spec" || ex_die "starting the consumers failed."
xp_members "$GROUP" 2 || ex_die "both members didn't get partitions."
sleep 12
xp_defer xp_rejoin lab-consumer-1
xp_step "Cut lab-consumer-1 off the network"
xp_isolate lab-consumer-1 || ex_die "labelling the pod failed."
sleep "$ISOLATED_S"
xp_step "Put it back"
xp_rejoin lab-consumer-1 || ex_die "removing the label failed."
xp_drain "$GROUP" "$TOPIC" || ex_die "the backlog didn't drain."
xp_lag_stop
sleep 10 # the zombie's delayed timeline events
xp_step "Drained"

xp_value evidence "$(xp_evidence "$GROUP" "$TOPIC" | jq -c '.evidence | {duplicates, gaps, covered}')"
xp_value takeover "$(xp_events "$GROUP" assigned,lost,commit-error,poll-error,processed,marker | jq -c "$XP_JQ"'
  ([.[] | select(.kind == "marker" and (.details.label | endswith("cut off the network"))) | .at] | last) as $cut
  | [.[] | select(.at > $cut)] as $after
  | ([$after[] | select(.instance == "lab-consumer-0" and .kind == "assigned" and (.details.partitions | length) > 0) | .at] | first) as $moved
  | {seconds: (if $moved then (($moved | ms) - ($cut | ms)) / 1000 else null end),
     zombie_ranges_after_the_cut: ([$after[] | select(.instance == "lab-consumer-1" and .kind == "processed" and ($moved == null or .at < $moved))] | length),
     zombie_told: ([$after[] | select(.instance == "lab-consumer-1" and (.kind | IN("lost", "commit-error", "poll-error"))) | .kind] | unique)}')"
xp_lag_table "$XP_BASE.csv" | xp_observe

xp_check "the policy cuts established connections: the coordinator misses the heartbeats and moves the partitions" \
  ".takeover.seconds != null and .takeover.seconds < $ISOLATED_S" '"after \(.takeover.seconds) s"'
xp_check "it takes about session.timeout.ms, not a rebalance round" \
  ".takeover.seconds != null and .takeover.seconds > $SESSION_TIMEOUT_MS / 1000 * 0.6" '"\(.takeover.seconds) s"'
xp_check "the zombie's work is done twice" '.evidence.duplicates > 0' '.evidence.duplicates'
xp_check "nothing is skipped" '.evidence.gaps == 0 and .evidence.covered == '"$COUNT" '.evidence.gaps'
xp_check "back on the network, the zombie learns it lost its partitions" '.takeover.zombie_told | length > 0' '.takeover.zombie_told'

xp_why "How did the zombie differ from G6's crash, seen from the coordinator, and seen from the data? What would have happened if it had written to an external database?"
xp_takeaway "a consumer can't know it has been replaced: side effects need idempotence or fencing (a transactional producer with the group's generation, or a conditional write)."
xp_finish
