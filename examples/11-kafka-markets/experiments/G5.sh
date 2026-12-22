#!/usr/bin/env bash
# G5: a rolling restart with and without static membership.
#
# Two consumers share a backlog. The pod of lab-consumer-1 crashes; the StatefulSet
# brings it back within session.timeout.ms. Once with
# group.instance.id = the pod name, once without.
#
# Usage: experiments/G5.sh [--count 80000] [--delay-ms 2] [--session-timeout-ms 30000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=80000 DELAY_MS=2 SESSION_TIMEOUT_MS=30000
xp_options "COUNT DELAY_MS SESSION_TIMEOUT_MS" "$@"

xp_begin G5 "a pod restart with static membership"
xp_book "ch. 4 (static group membership)"
xp_predict "A static member that returns within session.timeout.ms gets its partitions back from the coordinator's memory: lab-consumer-0 never hears of it. A dynamic member returns with a new member id: that is a join, so the group rebalances, and the partitions of its former self stay stuck until the session expires."
xp_param "Backlog" "$COUNT events, 6 partitions, $DELAY_MS ms per record"
xp_param "Restart" "lab-consumer-1 cut off the network, then deleted: it can't say goodbye; session.timeout.ms $SESSION_TIMEOUT_MS"

xp_idle 0 1
xp_topic "" 6 2; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

for arm in static dynamic; do
  GROUP="ex11.lab-consumer.$XP_SLUG-$arm"
  spec="{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,\"session_timeout_ms\":$SESSION_TIMEOUT_MS,\"static_membership\":$([[ "$arm" == static ]] && echo true || echo false)}"
  xp_step "$arm: start lab-consumer-0 and -1"
  xp_consumer 0 "$spec" && xp_consumer 1 "$spec" || ex_die "starting the consumers failed."
  xp_members "$GROUP" 2 || ex_die "$arm: both members didn't get partitions."
  sleep 10
  uid="$(xp_pod_uid lab-consumer-1)"
  xp_step "$arm: kill pod lab-consumer-1"
  xp_kill_pod lab-consumer-1 || ex_die "killing the pod failed."
  xp_pod_back lab-consumer-1 "$uid" || ex_die "lab-consumer-1 didn't come back."
  xp_step "$arm: the pod is back"
  sleep $(( SESSION_TIMEOUT_MS / 1000 + 10 )) # past the old session, so a late rebalance shows
  xp_value "$arm" "$(xp_events "$GROUP" assigned,revoked,lost,joined,processed,marker | jq -c "$XP_JQ"'
    ([.[] | select(.kind == "marker" and (.details.label | endswith("killed"))) | .at] | last) as $t
    | [.[] | select(.at > $t and .kind != "marker")] as $after
    | ([$after[] | select(.instance == "lab-consumer-1" and .kind == "joined") | .at] | first // "9") as $back
    | {rebalances_of_the_survivor: ([$after[] | select(.instance == "lab-consumer-0" and (.kind | IN("assigned", "revoked", "lost")))] | length),
       processing_again_after_s: ([$after[] | select(.instance == "lab-consumer-1" and .kind == "processed" and .at > $back) | ((.at | ms) - ($t | ms)) / 1000] | first // null),
       partitions_back: ([$after[] | select(.instance == "lab-consumer-1" and .kind == "assigned") | .details.partitions | length] | add // 0)}')"
  xp_release 0 1 || ex_die "$arm: the consumers didn't stop."
done

xp_jq '. as $e | "| Membership | Rebalances lab-consumer-0 saw | lab-consumer-1 processes again after |", "|---|---|---|",
  (("static", "dynamic") as $a | $e[$a] | "| \($a) | \(.rebalances_of_the_survivor) | \(.processing_again_after_s) s |")' | xp_observe

xp_check "static: the survivor sees no rebalance" '.static.rebalances_of_the_survivor == 0' '.static'
xp_check "static: the restarted member processes again before its old session would have expired" \
  ".static.processing_again_after_s != null and .static.processing_again_after_s < $SESSION_TIMEOUT_MS / 1000" '"\(.static.processing_again_after_s) s"'
xp_check "dynamic: the partitions of its former self are stuck until that session expires" \
  ".dynamic.processing_again_after_s != null and .dynamic.processing_again_after_s > $SESSION_TIMEOUT_MS / 1000 * 0.6 and .dynamic.processing_again_after_s > .static.processing_again_after_s" '"\(.dynamic.processing_again_after_s) s"'
xp_check "dynamic: the survivor is rebalanced" '.dynamic.rebalances_of_the_survivor >= 1' '.dynamic'

xp_why "Who owned lab-consumer-1's partitions while its pod was gone, and what did their lag do? What would have happened if the pod had needed longer than session.timeout.ms?"
xp_takeaway "static membership plus a session timeout longer than a pod restart makes a rolling deploy rebalance-free; the price is that a pod that is really dead is noticed that much later."
xp_finish
