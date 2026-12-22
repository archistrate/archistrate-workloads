#!/usr/bin/env bash
# G7: keys keep a security in order; null keys don't.
#
# The same events twice into 6 partitions, keyed by security_id and without keys.
# 6 consumers, one per partition, copy each topic into a one-partition topic: its
# log is the order in which the group processed the records.
#
# Usage: experiments/G7.sh [--count 12000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=12000
xp_options "COUNT" "$@"

xp_begin G7 "keys and order"
xp_book "ch. 3 (keys, the sticky partitioner), ch. 4"
xp_predict "With security_id as the key, a security lives in one partition and has one consumer at a time, so its seq order survives any number of consumers. Without keys the producer spreads it over all 6 partitions; six consumers run at their own pace, and its events are processed out of order."
xp_param "Runs" "$COUNT events each, seed 42, 500 events/s, linger.ms 20: \`key_mode\` security_id and none"
xp_param "Consumers" "6, \`commit: transactional\`, copying into a one-partition topic"

xp_idle 0 1 2 3 4 5
for arm in keyed null-keys; do
  xp_topic "-$arm" 6; TOPIC="$XP_TOPIC"
  xp_topic "-$arm.out" 1 8; OUT="$XP_TOPIC"
  mode=security_id; [[ "$arm" == keyed ]] || mode=none
  xp_step "$arm: publish $COUNT events into $TOPIC"
  xp_publish "-$arm" "$TOPIC" "$COUNT" "{\"seed\":42,\"pace\":500,\"linger_ms\":20,\"key_mode\":\"$mode\"}"
  GROUP="ex11.lab-consumer.$XP_SLUG-$arm"
  xp_step "$arm: 6 consumers copy it into $OUT"
  for n in 0 1 2 3 4 5; do
    xp_consumer "$n" "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":2,\"commit\":\"transactional\"}" \
      || ex_die "starting lab-consumer-$n failed."
  done
  xp_drain "$GROUP" "$TOPIC" || ex_die "$arm: the copy didn't finish."
  xp_value "${arm/-/_}" "$(jq -cn --argjson t "$(xp_audit "$TOPIC")" --argjson p "$(xp_audit "$OUT")" '{topic: $t, processed: $p}')"
  xp_release 0 1 2 3 4 5 || ex_die "$arm: the consumers didn't stop."
done

xp_jq '. as $e | "| Key | Securities on more than one partition | Most partitions of a security | Processed out of order |", "|---|---|---|---|",
  (("keyed", "null_keys") as $a | $e[$a] | "| \($a) | \(.topic.keys_on_several_partitions) of \(.topic.keys) | \(.topic.most_partitions_of_a_key) | \(.processed.reordered) of \(.processed.records) |")' | xp_observe

xp_check "keyed: every security is on one partition and processed in order" '.keyed | .topic.keys_on_several_partitions == 0 and .processed.reordered == 0' \
  '.keyed | {split: .topic.keys_on_several_partitions, reordered: .processed.reordered}'
xp_check "null keys: securities are spread and processed out of order" '.null_keys | .topic.keys_on_several_partitions > 0 and .processed.reordered > 0' \
  '.null_keys | {split: .topic.keys_on_several_partitions, reordered: .processed.reordered}'
xp_check "neither loses or duplicates a record" '[.keyed, .null_keys] | all(.processed.distinct == '"$COUNT"' and .processed.duplicates == 0)' \
  '[.keyed, .null_keys] | map(.processed | {distinct, duplicates})'

xp_why "Would one consumer instead of six have kept the null-key topic in order? (Read what a fetch returns.) What do null keys buy?"
xp_takeaway "key by the entity whose order matters; use null keys only for events that are independent of each other; a per-key sequence number makes disorder visible."
xp_finish
