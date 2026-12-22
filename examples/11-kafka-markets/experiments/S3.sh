#!/usr/bin/env bash
# S3: the Spark driver is killed; the checkpoint brings the stream back without a duplicate.
#
# Usage: experiments/S3.sh
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
xp_options "" "$@"

xp_begin S3 "a killed driver"
xp_book "ch. 14 (state and recovery)"
xp_predict "The driver dies between two micro-batches or inside one. The operator starts another; it reads the offsets, the state and the last batch id from S3 and runs the unfinished batch again with the same offsets. Iceberg's writer knows the batch ids it has committed, so a batch that had already been written isn't written twice: more rows, no duplicate bar, no minute without a bar."
xp_param "Fault" "\`kubectl delete pod <driver> --grace-period=0 --force\`"
xp_param "Stream" "bars only, trigger 5 s, from latest, a new checkpoint"

CP="s3-${XP_UTC:4:11}"
table() { jq -c '{rows, duplicates, missing_minutes: ([.dates[].missing_minutes] | add)}' <<<"$XP_TABLE"; }
xp_market_day 1200
# Earlier runs' bars stay in the table: compare with the state after this stream settled.
xp_spark_begin "{\"checkpoint\":\"$CP\",\"starting_offsets\":\"latest\",\"starting_timestamp\":null,\"spread\":false,\"trigger_s\":5}"
xp_step "Start the bars stream (checkpoint $CP)"
xp_spark_start true || ex_die "the bars stream didn't start."
xp_spark_table_until 120 '.rows >= 0' || ex_die "no table check."
rows0="$(jq .rows <<<"$XP_TABLE")"
xp_spark_table_until 300 ".rows > $rows0" || ex_die "no new bars."
xp_value before "$(table)"
driver="$(xp_comp spark-bars .spark.driver.name)"
xp_value query_id "$(xp_spark_query | jq -c .id)"
xp_step "Kill $driver"
xp_kill_pod "$driver" || ex_die "deleting the driver failed."
xp_spark_until 600 "$XP_SPARK_UP and .spark.driver.name != \"$driver\"" || ex_die "no new driver."
xp_step "A new driver runs"
xp_spark_table_until 300 ".rows > $(xp_jq .before.rows)" || ex_die "no new bars after the restart."
sleep 60
xp_spark_table_until 60 '.rows > 0' || true
xp_value after "$(table)"
xp_value query_id_after "$(xp_spark_query | jq -c .id)"
xp_step "Done"

xp_jq '. as $e | "| | Bars | Twice | Minutes without a bar |", "|---|---|---|---|", (("before", "after") as $s | $e[$s] | "| \($s) the kill | \(.rows) | \(.duplicates) | \(.missing_minutes) |"),
  "", "Query id before and after: `\(.query_id)`, `\(.query_id_after)`."' | xp_observe

xp_check "the stream goes on: more bars" '.after.rows > .before.rows' '"\(.before.rows) → \(.after.rows)"'
xp_check "no bar was written twice" '.after.duplicates == .before.duplicates' '.after.duplicates - .before.duplicates'
xp_check "no minute is missing" '.after.missing_minutes == .before.missing_minutes' '.after.missing_minutes - .before.missing_minutes'
xp_check "it is the same query, resumed from the checkpoint" '.query_id != null and .query_id == .query_id_after' '.query_id_after'

xp_why "Which half of exactly-once is Spark's and which is Iceberg's? What would a sink without batch ids (the Kafka query) have done?"
xp_takeaway "exactly-once ends at the sink: it needs a replayable source, a checkpoint and an idempotent or transactional write; test it by killing the driver, not by reading the docs."
xp_finish
