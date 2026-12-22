#!/usr/bin/env bash
# B5: maxOffsetsPerTrigger bounds Spark's micro-batches while it catches up.
#
# The bars stream replays the topic from the start with at most 500 records per
# micro-batch, then again without a practical limit.
#
# Usage: experiments/B5.sh [--limit 500]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
LIMIT=500
xp_options "LIMIT" "$@"

xp_begin B5 "bounded micro-batches"
xp_book "ch. 14 (stream processing design patterns); Spark's version of max.poll.records"
xp_predict "A stream that starts from earliest finds hours of backlog. Without a bound the first micro-batch takes all of it: one long batch, no output until it ends, and memory in proportion. With maxOffsetsPerTrigger the backlog becomes many batches of the same size, each shorter than the trigger."
xp_param "Stream" "bars only, from earliest, trigger 5 s"
xp_param "Limits" "$LIMIT and 1,000,000 records per micro-batch"

CP="b5-${XP_UTC:4:11}"
xp_market_day 900
xp_spark_begin "{\"checkpoint\":\"$CP-a\",\"starting_offsets\":\"earliest\",\"starting_timestamp\":null,\"spread\":false,\"trigger_s\":5,\"max_offsets_per_trigger\":$LIMIT}"
xp_value backlog "$(xp_get "/topics/$XP_TRADES" '[.partitions[] | .log_end_offset - .log_start_offset] | add')"
xp_step "Start with at most $LIMIT records per micro-batch"
xp_spark_start '.spark.progress.queries.bars_1m.batches >= 8' || ex_die "the bars stream didn't start."
STATS='{batches, max_batch_rows, recent: [.recent[] | {input_rows, trigger_ms}]}'
xp_value bounded "$(xp_spark_query | jq -c "$STATS")"
xp_spark_stop || ex_die "the bars stream didn't stop."
xp_step "Start with a limit of 1,000,000"
xp_patch spark-bars "{\"checkpoint\":\"$CP-b\",\"max_offsets_per_trigger\":1000000}" || ex_die "changing the spec failed."
xp_spark_start true || ex_die "the bars stream didn't start."
xp_value unbounded "$(xp_spark_query | jq -c "$STATS")"
xp_step "Done"

xp_jq '. as $e | "A backlog of \(.backlog) records.", "", "| Limit | Largest micro-batch | Longest after the first |", "|---|---|---|",
  (("bounded", "unbounded") as $a | $e[$a] | "| \($a) | \(.max_batch_rows) records | \([.recent[1:][].trigger_ms // 0] | max) ms |")' | xp_observe

xp_check "no micro-batch exceeds the limit" ".bounded.max_batch_rows <= $LIMIT" '.bounded.max_batch_rows'
xp_check "the limit is what bounds them: the backlog fills the batches" "([.bounded.recent[].input_rows] | max) >= $LIMIT * 0.8" '[.bounded.recent[].input_rows] | max'
xp_check "after the warm-up a batch is done within the 5 s trigger" '[.bounded.recent[2:][].trigger_ms // 0] | (sort | .[length / 2 | floor]) < 5000' '[.bounded.recent[2:][].trigger_ms] | sort | "median \(.[length / 2 | floor]) ms"'
xp_check "without a limit the first batch takes the whole backlog" '.unbounded.max_batch_rows >= .backlog * 0.8' '.unbounded.max_batch_rows'

xp_why "How long did the bounded stream need for the backlog, and what decided it? What would happen to the state store in the unbounded case with a day of data?"
xp_takeaway "always set maxOffsetsPerTrigger; choose it so a full batch fits the trigger with room to spare, because that room is the catch-up speed."
xp_finish
