#!/usr/bin/env bash
# D3: aborted transactions, isolation levels, and the last stable offset.
#
# ex11-lab copies a topic in transactions and aborts every 4th. Then it keeps one
# transaction open and lets another producer write behind it: read_committed
# readers stop at the last stable offset (LSO) until the transaction ends.
#
# Usage: experiments/D3.sh [--count 10000] [--batch 500] [--abort-every 4] [--hold-s 10] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=10000 BATCH=500 ABORT_EVERY=4 HOLD_S=10
xp_options "COUNT BATCH ABORT_EVERY HOLD_S" "$@"

xp_begin D3 "aborted transactions and isolation levels"
xp_book "ch. 8 (transactions, isolation.level, the LSO)"
xp_predict "An abort doesn't remove records: they stay in the log, followed by an abort marker. read_uncommitted sees them all, read_committed skips the aborted ones. An open transaction holds back more than its own records: read_committed stops at the LSO, so records written after it by anyone, even without a transaction, stay invisible until it ends."
xp_param "Copy" "$COUNT events in transactions of $BATCH; every ${ABORT_EVERY}th aborts"
xp_param "Open transaction" "$BATCH records, held for $HOLD_S s, with $BATCH plain records written behind it"

xp_topic -in 3; IN="$XP_TOPIC"
xp_topic -out 3 2; OUT="$XP_TOPIC"
xp_step "Publish $COUNT events into $IN"
xp_publish "" "$IN" "$COUNT" '{"seed":42}'
xp_step "Copy into $OUT; abort every ${ABORT_EVERY}th transaction; hold the last one open"
xp_value copy "$(xp_lab lab tx-copy --source "$IN" --target "$OUT" --batch "$BATCH" --abort-every "$ABORT_EVERY" --hold-s "$HOLD_S")" \
  || ex_die "tx-copy failed."
xp_step "Committed"

xp_jq '.copy | "| | read_committed | read_uncommitted | Last stable offset | High watermark |", "|---|---|---|---|---|",
  (.while_open | "| While the transaction is open | \(.read_committed) records | \(.read_uncommitted) | \(.last_stable_offset) | \(.high_watermark) |"),
  (.after_commit | "| After its commit | \(.read_committed) | \(.read_uncommitted) | \(.last_stable_offset) | \(.high_watermark) |"),
  "", "Offsets are summed over the partitions; they count the transaction markers too. \(.transactions.committed) transactions committed (\(.records_committed) records), \(.transactions.aborted) aborted (\(.records_aborted))."' | xp_observe

xp_check "read_committed sees the committed records only" '.copy | .while_open.read_committed == .records_committed' '.copy | "\(.while_open.read_committed) of \(.records_committed)"'
xp_check "read_uncommitted sees the aborted and the open ones too" \
  '.copy | .while_open.read_uncommitted == .source_records + .while_open.open_transaction_records + .while_open.plain_records_after_it and .records_aborted > 0' \
  '.copy.while_open.read_uncommitted'
xp_check "the open transaction holds the LSO back, for as long as it is open" \
  '.copy.while_open | .held_back > .open_transaction_records and .last_stable_offset_after_hold == .last_stable_offset' \
  '.copy.while_open | "\(.held_back) offsets for \(.held_s | floor) s"'
xp_check "after the commit both it and the plain records are visible, and the LSO reaches the end" \
  '.copy | .after_commit.read_committed == .records_committed + .while_open.open_transaction_records + .while_open.plain_records_after_it
    and .after_commit.last_stable_offset == .after_commit.high_watermark' '.copy.after_commit'

xp_why "Which lag would a monitoring tool show for a read_committed consumer while the transaction was open? What ends a transaction whose producer died?"
xp_takeaway "keep transactions short and transaction.timeout.ms low: one hung producer stalls every read_committed consumer of its partitions; set isolation.level explicitly, librdkafka and Java have different defaults."
xp_finish
