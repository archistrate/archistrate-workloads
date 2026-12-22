#!/usr/bin/env bash
# G1: a hot key concentrates load on one partition; a sector partitioner spreads it differently.
#
# Three runs of the same size into 6-partition topics: the default (murmur2 of
# security_id), half of all events on one security, and partitioning by sector.
# Then 6 consumers, one per partition, drain the hot topic.
#
# Usage: experiments/G1.sh [--count 24000] [--hot-share 0.5] [--delay-ms 2] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=24000 HOT_SHARE=0.5 DELAY_MS=2
xp_options "COUNT HOT_SHARE DELAY_MS" "$@"

xp_begin G1 "a hot key, and another partitioner"
xp_book "ch. 3 (partitions, custom partitioners), ch. 4 (partition count and parallelism)"
xp_predict "A partition is the unit of parallelism, and a key can't be split. With $HOT_SHARE of the events on one security, its partition gets at least that share, and its consumer finishes long after the other five are idle: adding consumers can't help. Partitioning by sector still keeps each security on one partition, but 11 sectors on 6 partitions spread differently."
xp_param "Runs" "$COUNT events each, seed 42, 6 partitions: default; \`skew: hot-key\` $HOT_SHARE; \`partitioner: sector\`"
xp_param "Consumers" "lab-consumer-0 … -5 on the hot topic, $DELAY_MS ms per record"

xp_idle 0 1 2 3 4 5
for arm in default hot sector; do
  xp_topic "-$arm" 6
  case "$arm" in
    default) spec='{"seed":42}' ;;
    hot) spec="{\"seed\":42,\"skew\":{\"mode\":\"hot-key\",\"hot_share\":$HOT_SHARE}}"; HOT_TOPIC="$XP_TOPIC" ;;
    sector) spec='{"seed":42,"partitioner":"sector"}' ;;
  esac
  xp_step "Publish $COUNT events into $XP_TOPIC ($spec)"
  xp_publish "-$arm" "$XP_TOPIC" "$COUNT" "$spec"
  xp_value "$arm" "$(xp_audit "$XP_TOPIC")"
done

GROUP="ex11.lab-consumer.$XP_SLUG"
xp_clock
xp_step "Start 6 consumers on the hot topic (group $GROUP)"
xp_lag_start "$GROUP" "$XP_BASE.csv"
for n in 0 1 2 3 4 5; do
  xp_consumer "$n" "{\"state\":\"running\",\"topic\":\"$HOT_TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,\"auto_commit_ms\":1000}" \
    || ex_die "starting lab-consumer-$n failed."
done
xp_members "$GROUP" 6 || ex_die "the 6 consumers didn't each get a partition."
xp_drain "$GROUP" "$HOT_TOPIC" || ex_die "the hot topic didn't drain."
sleep 3 # a last lag sample of zeros
xp_lag_stop
xp_step "Drained"
xp_value drained_at "$(xp_drained_at "$XP_BASE.csv")"
xp_value hot_partition "$(xp_jq '.hot.top_key.partitions[0]')"

{
  echo "| Partition | Default | Hot key | Sector |"
  echo "|---|---|---|---|"
  xp_jq '. as $e | range(6) as $p | [.default, .hot, .sector | [.partitions[] | select(.partition == $p) | .records] | first // 0] | "| \($p) | \(map(tostring) | join(" | ")) |"'
  echo
  xp_lag_table "$XP_BASE.csv"
} | xp_observe

TOP='([.partitions[].records] | max) / .records'
xp_check "without skew no partition holds more than 40% of the events" ".default | $TOP < 0.4" ".default | $TOP * 100 | round | \"\\(.)%\""
xp_check "the hot key's partition holds at least its share" ".hot | $TOP >= $HOT_SHARE" ".hot | $TOP * 100 | round | \"\\(.)%\""
xp_check "the hot partition's consumer finishes at least twice as late as the median one" \
  '(.hot_partition | tostring) as $h | .drained_at as $d | ([$d[]] | sort | .[(length / 2) | floor]) as $m | $d[$h] >= 2 * $m' \
  '(.hot_partition | tostring) as $h | .drained_at as $d | "partition \($h) at \($d[$h]) s, median \([$d[]] | sort | .[(length / 2) | floor]) s"'
xp_check "every partitioner keeps a security on one partition" '[.default, .hot, .sector] | all(.keys_on_several_partitions == 0)' \
  '[.default, .hot, .sector] | map(.keys_on_several_partitions)'
xp_check "the sector partitioner places the events differently" '.default.partitions != .sector.partitions' '.sector.partitions | map(.records)'

xp_why "Why can't a seventh consumer, or a faster assignor, help the hot partition? What does the lag of the *group* hide that the lag per partition shows?"
xp_takeaway "options for a hot key: a composite key (and what it does to ordering), a dedicated topic, faster processing of one partition; alert on the maximum lag per partition, not the sum."
xp_finish
