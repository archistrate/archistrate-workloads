#!/usr/bin/env bash
# D5: a sink killed mid-batch, and why its batches never depend on the wall clock.
#
# 1. The live lake-sink is killed with open batches: its restart replays from the
#    committed offsets.
# 2. A second sink replays the same stretch of the topic twice into a prefix of its
#    own, once with lake-sink's record-time rotation and once with wall-clock
#    rotation (the negative control): the same objects again, or overlapping ones.
#
# Usage: experiments/D5.sh
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
xp_options "" "$@"

xp_begin D5 "a sink killed mid-batch"
xp_book "ch. 7 (at-least-once consumers), ch. 9 (delivery semantics of a sink)"
xp_predict "The sink commits an offset only after the object with it is uploaded, so a crash loses nothing and reads some records twice. The second read must not show: a batch's bounds depend only on offsets and record times, so the replay writes the same object names again. With wall-clock rotation a replay cuts the stream elsewhere, and the lake gets objects that overlap."
xp_param "Sink" "\`rotate_s\` 20 (record time), one object per batch: \`<partition>-<first>-<last>.parquet\`"
xp_param "Replays" "two per rotation mode, from 2 minutes of record time ago"

COV='{clean, partitions: [.partitions[] | {partition, last, gaps: (.gaps | length), overlaps: (.overlaps | length), committed}]}'
xp_market_day 900
xp_step "Let lake-sink rotate every 20 s of record time"
xp_sink_rotation 20 || ex_die "the open batches didn't close."
deadline=$((SECONDS + 420))
until xp_get "/lake/coverage?topic=$XP_TRADES" '.clean and (.partitions | length) == 6 and all(.partitions[]; .objects > 0 and .committed != null)' >/dev/null 2>&1; do
  (( SECONDS < deadline )) || ex_die "the lake isn't clean before the experiment: see the Lake page."
  sleep 5
done
sleep 130 # two minutes of batches cut at 20 s, for the replays

open=0
deadline=$((SECONDS + 60))
while (( open == 0 && SECONDS < deadline )); do
  open="$(xp_comp lake-sink '[.instances[0].consumer.partitions[] | .batch_records // 0] | add')"
done
xp_value open_records "$open"
uid="$(xp_pod_uid lake-sink-0)"
xp_step "Kill lake-sink-0 with $open records in its open batches"
ex11_cut lake-sink-0 || ex_die "cutting lake-sink-0 off failed."
xp_value before "$(xp_get "/lake/coverage?topic=$XP_TRADES" "$COV")" # nothing it does from here on counts
xp_kill_pod lake-sink-0 || ex_die "killing lake-sink-0 failed."
xp_pod_back lake-sink-0 "$uid" || ex_die "lake-sink-0 didn't come back."
xp_step "It is back"
deadline=$((SECONDS + 300))
while :; do # every partition has a batch beyond where the old pod stopped
  xp_value after "$(xp_get "/lake/coverage?topic=$XP_TRADES" "$COV")"
  [[ "$(xp_jq '. as $e | all(.after.partitions[]; . as $p | .last > ([$e.before.partitions[] | select(.partition == $p.partition) | .last] | first))')" == true ]] && break
  (( SECONDS < deadline )) || break
  sleep 5
done

xp_step "Replay the last two minutes twice per rotation mode"
from="$(date -u -d "@$(( $(date +%s) / 20 * 20 - 120 ))" +%Y-%m-%dT%H:%M:%SZ)"
until_offsets="$(xp_sink_committed)"
for mode in record-time wall-clock; do
  prefix="raw/replay/$XP_SLUG-$mode/"
  for pass in 1 2; do
    xp_sink_replay "ex11.lake-sink.$XP_SLUG-$mode-$pass" "$prefix" "$from" "$until_offsets" "$([[ "$mode" == wall-clock ]] && echo true || echo false)" \
      || ex_die "the $mode replay $pass didn't catch up."
    xp_value "${mode/-/_}_$pass" "$(xp_lake_objects "$prefix$XP_TRADES/" | jq -c --argjson u "$until_offsets" "$XP_JQ_OVERLAPS"'
      # Only the stretch both passes had to cover: batches that start before the target.
      map(select(.first < $u[.partition | tostring])) | {objects: length, overlaps: overlaps, names: map(.name)}')"
    xp_step "$mode, pass $pass: $(xp_jq ".${mode/-/_}_$pass | \"\(.objects) objects, \(.overlaps) overlaps\"")"
    # The wall clock has moved on; so has the second pass's rotation.
    sleep 7
  done
done

xp_jq '. as $e | "| Rotation | Objects after pass 1 | After pass 2 | Overlapping batches |", "|---|---|---|---|",
  (("record_time", "wall_clock") as $m | "| \($m) | \($e["\($m)_1"].objects) | \($e["\($m)_2"].objects) | \($e["\($m)_2"].overlaps) |")' | xp_observe

xp_check "the kill hit open batches" '.open_records > 0' '.open_records'
xp_check "after the restart the lake has no gap, no overlap and nothing committed outside it" '.after.clean' \
  '.after | {gaps: ([.partitions[].gaps] | add), overlaps: ([.partitions[].overlaps] | add)}'
xp_check "every partition moved on" '. as $e | all(.after.partitions[]; . as $p | .last > ([$e.before.partitions[] | select(.partition == $p.partition) | .last] | first))' '.after.partitions | map(.last)'
xp_check "record-time rotation: the second replay writes the same objects again" '(.record_time_1.names - .record_time_2.names) == [] and (.record_time_2.names - .record_time_1.names) == [] and .record_time_2.overlaps == 0' \
  '{pass_1: .record_time_1.objects, pass_2: .record_time_2.objects}'
xp_check "wall-clock rotation: the second replay overlaps the first" '.wall_clock_2.overlaps > 0' '.wall_clock_2.overlaps'

xp_why "Which of the two properties (commit after upload, deterministic names) prevents loss, and which prevents duplicates? What would a reader of the lake see during the replay?"
xp_takeaway "at-least-once plus an idempotent write is effectively exactly-once; derive the write's identity from the input (topic, partition, offsets), never from the time or a random id."
xp_finish
