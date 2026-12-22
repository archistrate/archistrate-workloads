#!/usr/bin/env bash
# R2: restart Spark with its checkpoint, and without it from `latest` and `earliest`.
#
# Usage: experiments/R2.sh [--down-s 60]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
DOWN_S=60
xp_options "DOWN_S" "$@"

xp_begin R2 "a stream without its checkpoint"
xp_book "ch. 14 (state and reprocessing)"
xp_predict "The checkpoint holds the offsets and the state; Kafka knows neither, because Spark commits no offsets. With it, a restart continues: no bar twice. Without it, startingOffsets decides: latest skips what arrived while the stream was down (minutes without a bar), earliest reads everything again and writes the same bars a second time."
xp_param "Stream" "bars only, trigger 5 s; down for $DOWN_S s before each start"
xp_param "Checkpoints" "one for the first two starts, a new one for \`latest\`, another for \`earliest\`"

CP="r2-${XP_UTC:4:11}"
table() { jq -c '{rows, duplicates, missing_minutes: ([.dates[].missing_minutes] | add)}' <<<"$XP_TABLE"; }
restart() { # <spec json>
  xp_spark_stop || ex_die "the bars stream didn't stop."
  xp_patch spark-bars "$1" || ex_die "changing the spec failed."
  sleep "$DOWN_S"
  xp_spark_start true || ex_die "the bars stream didn't start."
}
xp_market_day 1500
xp_spark_begin "{\"checkpoint\":\"$CP\",\"starting_offsets\":\"earliest\",\"starting_timestamp\":null,\"spread\":false,\"trigger_s\":5,\"max_offsets_per_trigger\":null}"
xp_step "Start with a new checkpoint ($CP) from earliest"
xp_spark_start '.spark.progress.queries.bars_1m.last.input_rows < 5000' || ex_die "the bars stream didn't catch up."
xp_spark_table_until 300 '.rows > 0' || ex_die "no bars."
xp_value first "$(table)"

xp_step "Restart with the checkpoint"
restart '{}'
xp_spark_table_until 300 ".rows > $(xp_jq .first.rows)" || ex_die "no new bars after the restart."
sleep 30
xp_spark_table_until 60 '.rows > 0'
xp_value with_checkpoint "$(table)"

xp_step "Restart without it, from latest"
restart "{\"checkpoint\":\"$CP-l\",\"starting_offsets\":\"latest\"}"
xp_spark_table_until 420 "([.dates[].missing_minutes] | add) > $(xp_jq .with_checkpoint.missing_minutes)" || true
xp_value latest "$(table)"

xp_step "Restart without it, from earliest"
restart "{\"checkpoint\":\"$CP-e\",\"starting_offsets\":\"earliest\"}"
xp_spark_table_until 420 ".duplicates > $(xp_jq .latest.duplicates)" || true
xp_value earliest "$(table)"
xp_step "Done"

xp_jq '. as $e | "| Restart | Bars | Of them twice | Minutes without a bar |", "|---|---|---|---|",
  (("first", "with_checkpoint", "latest", "earliest") as $s | $e[$s] | "| \($s) | \(.rows) | \(.duplicates) | \(.missing_minutes) |"),
  "", "The table keeps the bars of earlier runs, so read the changes from row to row."' | xp_observe

xp_check "with the checkpoint: more bars, none twice, no hole" \
  '.with_checkpoint.rows > .first.rows and .with_checkpoint.duplicates == .first.duplicates and .with_checkpoint.missing_minutes == .first.missing_minutes' '[.first, .with_checkpoint]'
xp_check "latest without it: minutes without a bar, none twice" '.latest.missing_minutes > .with_checkpoint.missing_minutes and .latest.duplicates == .with_checkpoint.duplicates' '.latest'
xp_check "earliest without it: bars written again" '.earliest.duplicates > .latest.duplicates' '.earliest.duplicates'

xp_why "Which of the two losses could you repair afterwards, and how? Why does Kafka show no lag for this stream?"
xp_takeaway "back up and version checkpoints like data; before deleting one, decide between a gap and duplicates, and make the sink idempotent (MERGE by key) if you choose duplicates."
xp_finish
