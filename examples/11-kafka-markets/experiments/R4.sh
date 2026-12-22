#!/usr/bin/env bash
# R4: the replay horizon: a group whose committed offsets are no longer in the log.
#
# A consumer stops halfway. DeleteRecords (what retention does, on demand) moves
# the log start past its committed offsets. Then it comes back.
#
# Usage: experiments/R4.sh [--count 8000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=8000
xp_options "COUNT" "$@"

xp_begin R4 "offsets that have left the log"
xp_book "ch. 4 (auto.offset.reset), ch. 6 (retention and segments)"
xp_predict "A committed offset is only a number. When the log start moves past it, the next fetch gets OFFSET_OUT_OF_RANGE and auto.offset.reset takes over: with earliest the consumer continues at the new log start, silently. The records in between are lost to this group, and its lag looks healthy."
xp_param "Topic" "$COUNT events, 1 partition"
xp_param "Fault" "the consumer stops at about a quarter; records are deleted up to the middle; \`auto.offset.reset\` earliest"

xp_idle 0
xp_topic "" 1; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'
GROUP="ex11.lab-consumer.$XP_SLUG"
xp_step "Start lab-consumer-0"
xp_consumer 0 "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":2,\"commit\":\"after\"}" || ex_die "starting lab-consumer-0 failed."
deadline=$((SECONDS + 120))
until (( $(xp_left "$GROUP" "$TOPIC" 2>/dev/null || echo "$COUNT") < COUNT * 3 / 4 )); do
  (( SECONDS < deadline )) || ex_die "lab-consumer-0 doesn't progress."
  sleep 1
done
xp_consumer 0 '{"state":"stopped"}' && xp_phase_until 60 stopped 0 || ex_die "lab-consumer-0 didn't stop."
xp_step "Stopped"
# Delete up to the middle, or a hundred records past the committed offset where the group got further.
xp_group "$GROUP" '[.partitions[] | {partition, committed: (.committed // 0), log_end}]' >"$XP_JAR/committed.json"
xp_value plan "$(jq -c 'map(. + {delete_before: ([([(.log_end / 2 | floor), .committed + 100] | max), .log_end] | min)})' "$XP_JAR/committed.json")"
xp_step "Delete the records up to the middle"
xp_send POST "/topics/$TOPIC/delete-records" "$(jq -cn --arg t "$TOPIC" --argjson p "$(xp_jq '[.plan[] | {partition, offset: .delete_before}] | tojson')" '{confirm: $t, partitions: $p}')" \
  || ex_die "deleting records failed."
xp_value log_start "$(xp_get "/topics/$TOPIC" '[.partitions[] | {partition: .id, log_start: .log_start_offset}]')"
xp_step "Start lab-consumer-0 again"
xp_mark "R4: back"
xp_consumer 0 '{"state":"running"}' || ex_die "restarting lab-consumer-0 failed."
xp_drain "$GROUP" "$TOPIC" 180 || ex_die "the topic didn't drain."
xp_step "Drained"
xp_value resumed "$(xp_events "$GROUP" processed,marker | jq -c '([.[] | select(.kind == "marker" and .details.label == "R4: back") | .at] | last) as $t
  | [.[] | select(.kind == "processed" and .at > $t) | .details] | group_by(.partition) | map({partition: .[0].partition, first: (map(.first) | min)})')"
xp_value lost "$(xp_jq '. as $e | [.plan[] | . as $p | ($e.log_start[] | select(.partition == $p.partition) | .log_start) - $p.committed] | {records: add, partitions: length} | tojson')"

xp_jq '. as $e | "| Partition | Committed | Log start after the delete | First record read again |", "|---|---|---|---|",
  (.plan[] | . as $p | "| \(.partition) | \(.committed) | \($e.log_start[] | select(.partition == $p.partition) | .log_start) | \([$e.resumed[] | select(.partition == $p.partition) | .first] | first // "–") |")' | xp_observe

xp_check "the log start moved past every committed offset" '. as $e | all(.plan[]; . as $p | ($e.log_start[] | select(.partition == $p.partition) | .log_start) > $p.committed)' '.log_start | map(.log_start)'
xp_check "the consumer continues at the log start (auto.offset.reset = earliest)" \
  '. as $e | (.resumed | length) > 0 and all(.resumed[]; . as $r | .first == ($e.log_start[] | select(.partition == $r.partition) | .log_start))' '.resumed | map(.first)'
xp_check "the records in between were never processed, and no error said so" '.lost.records > 0' '.lost.records'

xp_why "What would latest and none have done? How could the group have noticed the hole (the trades have a seq)?"
xp_takeaway "retention must exceed the longest outage you want to survive; alert when a group's committed offset comes close to the log start; use auto.offset.reset=none where a silent skip is unacceptable."
xp_finish
