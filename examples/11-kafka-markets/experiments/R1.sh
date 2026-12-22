#!/usr/bin/env bash
# R1: rebuild a stretch of history from a timestamp, with the sink and with Spark.
#
# 1. A second lake-sink in a new consumer group starts at a wall-clock time and
#    writes into its own prefix: the same objects as the live sink's, byte for byte.
# 2. The bars stream starts at the same time with a new checkpoint
#    (startingTimestamp): the batch job finds its bars equal.
#
# Usage: experiments/R1.sh [--minutes 4] [--spark on|off]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
MINUTES=4 SPARK=on
xp_options "MINUTES SPARK" "$@"

xp_begin R1 "rebuilding from a timestamp"
xp_book "ch. 4 (consuming records with specific offsets), ch. 12 (resetting offsets)"
xp_predict "offsetsForTimes turns a time into one offset per partition, and the log is still there: a new group (or a new checkpoint) reads the same records again and disturbs nobody. Because the sink's batches are cut by record time and offset, a replay that starts on a rotation boundary writes identical files. Spark's bars from that time on equal the batch job's."
xp_param "Window" "the last $MINUTES minutes of record time, from a 20 s boundary; the live stream"
xp_param "Sink" "group and prefix of its own, \`rotate_s\` 20 as the live one"
[[ "$SPARK" == on ]] && xp_param "Spark" "a new checkpoint, \`starting_timestamp\` = the window's start"

xp_market_day $(( MINUTES * 60 + ($([[ "$SPARK" == on ]] && echo 1200 || echo 720)) ))
[[ "$SPARK" == off ]] || xp_spark_begin "{\"checkpoint\":\"r1-${XP_UTC:4:11}\",\"spread\":false,\"starting_timestamp\":null}"
xp_step "Let lake-sink rotate every 20 s of record time, then $MINUTES minutes pass"
xp_sink_rotation 20 || ex_die "the open batches didn't close."
sleep $(( MINUTES * 60 + 40 ))
from_s=$(( $(date +%s) / 20 * 20 - MINUTES * 60 ))
from="$(date -u -d "@$from_s" +%Y-%m-%dT%H:%M:%S.000000Z)"
to="$(xp_sink_committed)"
xp_step "Replay from $from up to the live sink's committed offsets"
prefix="raw/replay/$XP_SLUG/"
xp_sink_replay "ex11.lake-sink.$XP_SLUG" "$prefix" "$from" "$to" || ex_die "the replay didn't catch up."
xp_step "Compare the two listings"
xp_lake_objects "raw/$XP_TRADES/" >"$XP_JAR/live.json"
xp_lake_objects "$prefix$XP_TRADES/" >"$XP_JAR/replay.json"
# The replay's first batch per partition defines the window; both sides up to the target.
xp_value sink "$(jq -cn --slurpfile l "$XP_JAR/live.json" --slurpfile r "$XP_JAR/replay.json" --argjson to "$to" '
  ($r[0] | group_by(.partition) | map({key: (.[0].partition | tostring), value: (map(.first) | min)}) | from_entries) as $from
  | def window: map(select((.partition | tostring) as $p | $from[$p] != null and .first >= $from[$p] and .last < $to[$p]));
  ($l[0] | window) as $a | ($r[0] | window) as $b
  | {live: ($a | length), replayed: ($b | length), partitions: ($from | length), bytes: ([$b[].size] | add),
     only_live: (($a | map(.name)) - ($b | map(.name)) | length), only_replayed: (($b | map(.name)) - ($a | map(.name)) | length),
     different_content: ([$a[] | . as $x | $b[] | select(.name == $x.name and (.etag != $x.etag or .size != $x.size))] | length)}')"
xp_jq '.sink | "| | Live sink | Replay |", "|---|---|---|", "| Objects in the window | \(.live) | \(.replayed) |",
  "| Only there | \(.only_live) | \(.only_replayed) |", "", "\(.replayed - .only_replayed - .different_content) objects have the same name, size and ETag; \(.different_content) differ."' | xp_observe

xp_check "the replay covers every partition" '.sink.partitions == 6 and .sink.replayed > 6' '.sink | "\(.replayed) objects, \(.partitions) partitions"'
xp_check "it writes the same objects as the live sink did" '.sink.only_live == 0 and .sink.only_replayed == 0' '.sink | {only_live, only_replayed}'
xp_check "with the same content (size and ETag)" '.sink.different_content == 0' '.sink.different_content'

if [[ "$SPARK" == on ]]; then
  checkpoint="$(xp_comp spark-bars .desired.checkpoint)"
  xp_patch spark-bars "{\"starting_timestamp\":\"$from\"}" || ex_die "setting starting_timestamp failed."
  xp_step "Start the bars stream at $from (checkpoint $checkpoint)"
  xp_spark_start '.spark.progress.queries.bars_1m.last.input_rows < 5000 and .spark.progress.ledger_error == null' || ex_die "the bars stream didn't catch up."
  xp_spark_table_until 300 '.rows > 0' || ex_die "no bars."
  sleep 60 # closed minutes beyond the replayed window
  xp_value spark_input "$(xp_spark_query | jq -c '{input_rows}')"
  sim_date="$(xp_spark_query | jq -r '.last.watermark[:10]')"
  xp_step "Stop it; recompute $sim_date from the lake"
  xp_spark_stop || ex_die "the bars stream didn't stop."
  xp_reconcile "$sim_date" "$checkpoint" || ex_die "the reconcile run failed."
  xp_value spark "$(jq -c '{verdict, bars, trades, dropped}' <<<"$XP_REPORT")"
  xp_jq '.spark | "Spark from the timestamp: \(.bars.compared) bars compared with the batch job, \(.bars.equal) equal (verdict: \(.verdict))."' | xp_observe
  xp_check "Spark's bars from that time on equal the batch job's" '.spark | .verdict == "equal" and .bars.compared > 0 and .bars.equal == .bars.compared' '.spark | {verdict, compared: .bars.compared, equal: .bars.equal}'
fi

xp_why "Why did the window have to start on a rotation boundary for the files to match? What is the *record* timestamp here, and what would a replay by event time need?"
xp_takeaway "a replay needs three things: retention that still covers it, a new group or checkpoint so nobody else is disturbed, and an output that tolerates the overlap (a new location, or idempotent writes)."
xp_finish
