#!/usr/bin/env bash
# G3: eager, cooperative and KIP-848 rebalances: what a third consumer takes away from the first two.
#
# One backlog, three groups in turn: the range assignor (eager), cooperative-sticky,
# and the consumer protocol. Two consumers run; a third joins, then leaves.
#
# Usage: experiments/G3.sh [--count 60000] [--delay-ms 2] [--phase 15] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=60000 DELAY_MS=2 PHASE=15
xp_options "COUNT DELAY_MS PHASE" "$@"

xp_begin G3 "eager, cooperative and KIP-848 rebalances"
xp_book "ch. 4 (partition assignment strategies, rebalances)"
xp_predict "Scaling from 2 to 3 consumers has to move 2 of 6 partitions. An eager assignor (range) makes both members revoke all 6 first: the whole group stops for the rebalance. cooperative-sticky revokes only the 2 that move, and so does the broker-side assignment of KIP-848."
xp_param "Backlog" "$COUNT events, 6 partitions; $DELAY_MS ms per record"
xp_param "Phases" "2 consumers for $PHASE s, a third joins, $PHASE s later it stops"

xp_idle 0 1 2
xp_topic "" 6 2; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

for arm in eager cooperative kip848; do
  case "$arm" in
    eager) protocol='"group_protocol":"classic","assignor":"range"' ;;
    cooperative) protocol='"group_protocol":"classic","assignor":"cooperative-sticky"' ;;
    kip848) protocol='"group_protocol":"consumer"' ;;
  esac
  GROUP="ex11.lab-consumer.$XP_SLUG-$arm"
  spec="{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,$protocol}"
  xp_step "$arm: start lab-consumer-0 and -1"
  xp_consumer 0 "$spec" && xp_consumer 1 "$spec" || ex_die "starting the consumers failed."
  xp_members "$GROUP" 2 || ex_die "$arm: the first two members didn't both get partitions."
  sleep "$PHASE"
  xp_step "$arm: lab-consumer-2 joins"
  xp_mark "$arm: scale out"
  xp_consumer 2 "$spec" || ex_die "starting lab-consumer-2 failed."
  xp_members "$GROUP" 3 || ex_die "$arm: the third member got no partitions."
  sleep "$PHASE"
  xp_step "$arm: lab-consumer-2 leaves"
  xp_mark "$arm: scale in"
  xp_consumer 2 '{"state":"stopped"}' || ex_die "stopping lab-consumer-2 failed."
  xp_members "$GROUP" 2 || ex_die "$arm: the group didn't shrink to two members."
  sleep 5
  xp_mark "$arm: done"
  sleep 2 # the marker reaches the console's timeline
  # Per phase: partitions the first two members gave up, and the longest a partition had no owner.
  xp_value "$arm" "$(xp_events "$GROUP" assigned,revoked,lost,marker | jq -c --arg a "$arm" "$XP_JQ"'
    def at($l): [.[] | select(.kind == "marker" and .details.label == "\($a): \($l)") | .at] | last;
    . as $all | {scale_out: [at("scale out"), at("scale in")], scale_in: [at("scale in"), at("done")]}
    | map_values(. as $w | [$all[] | select(.kind != "marker" and .at >= $w[0] and .at < $w[1])] as $e
      | {revoked_from_the_first_two: ([$e[] | select((.kind == "revoked" or .kind == "lost") and .instance != "lab-consumer-2")
           | .details.partitions | length] | add // 0),
         longest_without_owner_s: ([$e[] | .at as $t | .kind as $k | .details.partitions[]? | {p: .partition, k: $k, t: $t}]
           | group_by(.p) | map(. as $x | [range(1; length) | select($x[.].k == "assigned" and $x[. - 1].k != "assigned")
               | (($x[.].t | ms) - ($x[. - 1].t | ms)) / 1000] | max // 0) | max // 0 | r1)})')"
  xp_release 0 1 2 || ex_die "$arm: the consumers didn't stop."
done

xp_jq '. as $e | "| Protocol | Join: revoked from the first two | Longest without an owner | Leave: revoked | Longest without an owner |", "|---|---|---|---|---|",
  (("eager", "cooperative", "kip848") as $a | $e[$a] | "| \($a) | \(.scale_out.revoked_from_the_first_two) of 6 | \(.scale_out.longest_without_owner_s) s | \(.scale_in.revoked_from_the_first_two) | \(.scale_in.longest_without_owner_s) s |")' | xp_observe

xp_check "eager: the join takes all 6 partitions away from the first two members" '.eager.scale_out.revoked_from_the_first_two == 6' '.eager.scale_out'
xp_check "cooperative-sticky: only the partitions that move are revoked (2)" '.cooperative.scale_out.revoked_from_the_first_two | . >= 1 and . <= 3' '.cooperative.scale_out'
xp_check "KIP-848: only the partitions that move are revoked (2)" '.kip848.scale_out.revoked_from_the_first_two | . >= 1 and . <= 3' '.kip848.scale_out'
xp_check "the leave: eager revokes all 4 partitions the others hold, the other two nothing" \
  '.eager.scale_in.revoked_from_the_first_two == 4 and .cooperative.scale_in.revoked_from_the_first_two == 0 and .kip848.scale_in.revoked_from_the_first_two == 0' \
  '[.eager, .cooperative, .kip848] | map(.scale_in.revoked_from_the_first_two)'

xp_why "Where does each protocol compute the assignment, and what does a member wait for before it may read again? Why does cooperative rebalancing need two rounds?"
xp_takeaway "never deploy an eager assignor on a group that scales or rolls often; migrating from eager to cooperative takes two rolling restarts; KIP-848 moves the assignor to the broker."
xp_finish
