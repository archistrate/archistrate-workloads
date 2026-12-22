#!/usr/bin/env bash
# G2: adding partitions mid-stream moves keys and breaks their order.
#
# A run publishes into 3 partitions; while it runs, the topic grows to 6. Then 6
# consumers, one per partition, copy every record into a one-partition topic:
# its log is the order in which the group processed the records.
# (G7's keyed arm is the control: the same pipeline without the change.)
#
# Usage: experiments/G2.sh [--count 24000] [--pace 600] [--grow-at 12] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=24000 PACE=600 GROW_AT=12
xp_options "COUNT PACE GROW_AT" "$@"

xp_begin G2 "adding partitions mid-stream"
xp_book "ch. 3 (keys and partitions), ch. 4"
xp_predict "The partition is murmur2(key) mod n. With n going from 3 to 6, about half of the securities move to a new partition, but their old records stay where they were. Each partition is still in order. A security that moved has its history in one partition and its future in another, read by two consumers at once: it is processed out of order."
xp_param "Run" "$COUNT events at $PACE/s, seed 42; the producer refreshes its metadata every 10 s"
xp_param "Topic" "3 partitions, grown to 6 at t = $GROW_AT s"
xp_param "Consumers" "6, \`commit: transactional\`, copying into a one-partition topic"

xp_idle 0 1 2 3 4 5
xp_topic "" 3 2; TOPIC="$XP_TOPIC"
xp_topic .out 1 8; OUT="$XP_TOPIC"
xp_clock
xp_step "Start the run into $TOPIC (3 partitions)"
xp_publish_start "" "$TOPIC" "$COUNT" "{\"seed\":42,\"pace\":$PACE}"
sleep "$GROW_AT"
xp_step "Grow $TOPIC to 6 partitions"
xp_send POST "/topics/$TOPIC/partitions" "{\"count\":6,\"confirm\":\"$TOPIC\"}" || ex_die "adding partitions failed."
xp_run_wait "$XP_SLUG" 300 >/dev/null || ex_die "the run didn't finish."
xp_step "Published"
xp_value topic "$(xp_audit "$TOPIC")"

GROUP="ex11.lab-consumer.$XP_SLUG"
xp_step "6 consumers copy it into $OUT"
for n in 0 1 2 3 4 5; do
  xp_consumer "$n" "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":2,\"commit\":\"transactional\"}" \
    || ex_die "starting lab-consumer-$n failed."
done
xp_drain "$GROUP" "$TOPIC" || ex_die "the copy didn't finish."
xp_step "Drained"
xp_value processed "$(xp_audit "$OUT")"

xp_jq '"| | In the topic, per partition | As processed |", "|---|---|---|",
  "| Records | \(.topic.records) | \(.processed.records) |",
  "| Securities on more than one partition | \(.topic.keys_on_several_partitions) of \(.topic.keys) | – |",
  "| Records out of order for their security | \(.topic.reordered) | \(.processed.reordered) |"' | xp_observe

xp_check "nothing is lost or duplicated by the change" '[.topic, .processed] | all(.distinct == '"$COUNT"' and .duplicates == 0 and .missing == 0)' \
  '[.topic, .processed] | map({distinct, duplicates, missing})'
xp_check "about half of the securities have records on two partitions" '.topic | .keys_on_several_partitions / .keys | . > 0.2 and . < 0.8' \
  '.topic | "\(.keys_on_several_partitions) of \(.keys)"'
xp_check "each partition is still in order" '.topic.reordered == 0' '.topic.reordered'
xp_check "the group processes records out of order" '.processed.reordered > 0' '.processed.reordered'

xp_why "Kafka promises order per partition, and it kept that promise. Which promise did the application rely on? Why did only some securities move?"
xp_takeaway "size partitions for the future; to grow a keyed topic, drain it first (stop producers, wait for lag 0, grow, resume) or write to a new topic; or make consumers order by a per-key sequence."
xp_finish
