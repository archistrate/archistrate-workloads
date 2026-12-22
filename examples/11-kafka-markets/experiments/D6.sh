#!/usr/bin/env bash
# D6: a consumer crashes mid-batch: commit before, after, or in the transaction.
#
# One consumer, three commit strategies, the same crash in the middle of a batch
# (crash_after), and a restart. Timeline: what was processed. Output topic of the
# transactional arm: what a read_committed reader gets.
#
# Usage: experiments/D6.sh [--count 6000] [--crash-after 2750] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=6000 CRASH_AFTER=2750
xp_options "COUNT CRASH_AFTER" "$@"

xp_begin D6 "commit strategies against a crash"
xp_book "ch. 4 (commits and offsets), ch. 7 (processing guarantees), ch. 8 (consume-transform-produce)"
xp_predict "The crash comes after $CRASH_AFTER records, in the middle of a batch of up to 500. Committed before processing, the rest of the batch is lost (at most once). Committed after, the first part is processed again (at least once). In a transaction the output and the offsets commit together: the work is done twice, but the first output is aborted, so a read_committed reader sees each record once."
xp_param "Input" "$COUNT events, 6 partitions; one consumer, 2 ms per record"
xp_param "Crash" "exit 137 after $CRASH_AFTER records, then a restart; session.timeout.ms 6000"

xp_idle 0
xp_topic "" 6; TOPIC="$XP_TOPIC"
xp_topic .out 6; OUT="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

for commit in before after transactional; do
  GROUP="ex11.lab-consumer.$XP_SLUG-$commit"
  xp_step "$commit: start lab-consumer-0, crash after $CRASH_AFTER records"
  xp_consumer 0 "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":2,\"commit\":\"$commit\",\"session_timeout_ms\":6000,\"crash_after\":$CRASH_AFTER}" \
    || ex_die "starting lab-consumer-0 failed."
  xp_phase_until 120 crashed 0 || ex_die "$commit: lab-consumer-0 didn't crash."
  xp_step "$commit: crashed; start it again"
  xp_consumer 0 '{"crash_after":null}' || ex_die "restarting lab-consumer-0 failed."
  xp_drain "$GROUP" "$TOPIC" 180 || ex_die "$commit: the topic didn't drain."
  xp_value "$commit" "$(xp_evidence "$GROUP" "$TOPIC" | jq -c '.evidence | {processed: .records, distinct: .covered, duplicates, gaps}')"
  xp_release 0 || ex_die "$commit: lab-consumer-0 didn't stop."
done
xp_value output "$(xp_audit "$OUT")"
xp_value output_uncommitted "$(xp_audit "$OUT" --read-uncommitted)"

xp_jq '. as $e | "| Commit | Processed | Distinct | Twice | Never |", "|---|---|---|---|---|",
  (("before", "after", "transactional") as $c | $e[$c] | "| \($c) | \(.processed) | \(.distinct) | \(.duplicates) | \(.gaps) |"),
  "", "The transactional output: \(.output.distinct) distinct records and \(.output.duplicates) duplicates for read_committed; \(.output_uncommitted.records) records for read_uncommitted, the aborted ones included."' | xp_observe

xp_check "before: the rest of the batch is lost, nothing is done twice" '.before | .gaps > 0 and .gaps < 500 and .duplicates == 0' '.before | {gaps, duplicates}'
xp_check "after: part of the batch is done twice, nothing is lost" '.after | .duplicates > 0 and .duplicates < 500 and .gaps == 0' '.after | {gaps, duplicates}'
xp_check "transactional: read_committed gets every record once" ".output | .distinct == $COUNT and .duplicates == 0 and .missing == 0" '.output | {distinct, duplicates, missing}'
xp_check "although part of the work was done twice, and nothing was skipped" '.transactional | .duplicates > 0 and .gaps == 0' '.transactional | {duplicates, gaps}'

xp_why "Which strategy does auto-commit resemble, and when does it behave like the other one? Why does the transactional arm still need a downstream read_committed?"
xp_takeaway "default to commit-after-processing with idempotent processing; use transactions for Kafka-to-Kafka; commit-before only for data you can afford to lose."
xp_finish
