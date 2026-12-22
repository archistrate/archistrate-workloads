#!/usr/bin/env bash
# S1: late events behind the watermark, counted and explained.
#
# 10% of the events arrive up to 600 simulated seconds late against a watermark of
# 120. The batch job recomputes the day from the lake, which kept them all.
#
# Usage: experiments/S1.sh [--late-pct 10] [--late-max-s 600]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
LATE_PCT=10 LATE_MAX_S=600
xp_options "LATE_PCT LATE_MAX_S" "$@"

xp_begin S1 "late events and the watermark"
xp_book "ch. 14 (time windows, out-of-order events)"
xp_predict "The watermark is the promise after which a minute is closed: a trade more than 120 simulated seconds behind the newest one is dropped, silently as far as the bars show. The batch job has every trade. So batch − stream must be exactly the number of rows Spark says it dropped, and every bar that differs must be explained by them."
xp_param "Fault" "\`late_pct\` $LATE_PCT, \`late_max_s\` $LATE_MAX_S until 50 rows are dropped, then none for 90 s"
xp_param "Stream" "watermark 120 simulated seconds (12 s of wall time at 10×), a new checkpoint"

CP="s1-${XP_UTC:4:11}"
xp_market_day 1500
xp_sink_rotation 20 || ex_die "the open batches didn't close."
xp_spark_begin "{\"checkpoint\":\"$CP\",\"starting_offsets\":\"earliest\",\"starting_timestamp\":null,\"spread\":false,\"watermark_s\":120,\"max_offsets_per_trigger\":null}"
xp_step "Start the bars stream (checkpoint $CP) and let it catch up"
xp_spark_start '.spark.progress.queries.bars_1m.last.input_rows < 5000 and .spark.progress.ledger_error == null' || ex_die "the bars stream didn't catch up."
xp_step "$LATE_PCT% of the events up to $LATE_MAX_S simulated s late"
xp_set market-sim "{\"late_pct\":$LATE_PCT,\"late_max_s\":$LATE_MAX_S}"
xp_spark_until 600 '.spark.progress.queries.bars_1m.rows_dropped_by_watermark >= 50' || ex_die "nothing was dropped."
sim_date="$(xp_spark_query | jq -r '.last.watermark[:10]')"
xp_step "Punctual again; let the watermark and the lake pass the late trades"
xp_patch market-sim '{"late_pct":0}' || ex_die "changing market-sim failed."
sleep 90
xp_value stream "$(xp_spark_query | jq -c '{input_rows, rows_dropped_by_watermark}')"
xp_spark_stop || ex_die "the bars stream didn't stop."
xp_step "Recompute $sim_date from the lake"
xp_reconcile "$sim_date" "$CP" || ex_die "the reconcile run failed."
xp_value report "$(jq -c '{verdict, bars, trades, dropped}' <<<"$XP_REPORT")"

xp_jq '.report | "| | |", "|---|---|", "| Bars compared | \(.bars.compared) |", "| Equal | \(.bars.equal) |", "| Explained by late trades | \(.bars.explained) |",
  "| Unexplained | \(.bars.unexplained) |", "| Trades in batch − stream | \(.trades.difference) |", "| Dropped by the watermark (Spark) | \(.dropped.dropped_by_watermark) |",
  "| … of them in minutes still open, on another date, or duplicates | \(.dropped | .in_open_minutes + .other_dates + .late_duplicates) |"' | xp_observe

xp_check "the stream dropped late trades" '.report.dropped.dropped_by_watermark > 0' '.report.dropped.dropped_by_watermark'
xp_check "batch − stream is exactly what Spark dropped" \
  '.report | .trades.difference > 0 and .trades.difference == (.dropped | .dropped_by_watermark - .in_open_minutes - .other_dates - .late_duplicates)' '.report | "\(.trades.difference) = \(.dropped.dropped_by_watermark) dropped"'
xp_check "every bar that differs is explained" '.report | .verdict == "explained" and .bars.explained > 0 and .bars.unexplained == 0' '.report.bars | {explained, unexplained}'

xp_why "What would a watermark of 600 s have cost (S2), and what would it have saved? Who should be told that rows were dropped?"
xp_takeaway "the watermark is a business decision about how long to wait; export numRowsDroppedByWatermark, and have a batch path that corrects the stream."
xp_finish
