#!/usr/bin/env bash
# S2: state grows with the watermark delay, and stops growing there.
#
# The bars stream (deduplication + 1-minute windows, RocksDB) with a watermark of
# 60 and of 1,200 simulated seconds: the rows and bytes of state once it is steady.
#
# Usage: experiments/S2.sh [--short-s 60] [--long-s 1200]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
SHORT_S=60 LONG_S=1200
xp_options "SHORT_S LONG_S" "$@"

xp_begin S2 "how large the state gets"
xp_book "ch. 14 (state, windows, tables)"
xp_predict "dropDuplicatesWithinWatermark remembers an event_id until the watermark passes its event time plus the delay, and the watermark itself is one delay behind: a time to live of twice the delay. So the state holds about (2 × delay × event rate) rows, plus the open windows. Twenty times the delay gives up to twenty times the rows, and in both cases the number levels off instead of growing with the stream."
xp_param "Stream" "bars only, from latest, trigger 5 s, a new checkpoint each"
xp_param "Watermarks" "$SHORT_S and $LONG_S simulated seconds ($((SHORT_S / 10)) and $((LONG_S / 10)) s of wall time at 10×)"

CP="s2-${XP_UTC:4:11}"
state() { xp_spark_query | jq -c '{batch: .last.batch_id, rows: .last.state_rows, bytes: .last.state_bytes, input: .input_rows}'; }
driver() { xp_comp spark-bars .spark.driver.name; }
xp_market_day $(( 1200 + LONG_S * 4 / 10 ))
xp_spark_begin "{\"checkpoint\":\"$CP-short\",\"starting_offsets\":\"latest\",\"starting_timestamp\":null,\"spread\":false,\"trigger_s\":5,\"watermark_s\":$SHORT_S}"
for arm in "short $SHORT_S" "long $LONG_S"; do
  name="${arm% *}" delay="${arm#* }"
  xp_step "Watermark $delay s"
  xp_patch spark-bars "{\"checkpoint\":\"$CP-$name\",\"watermark_s\":$delay}" || ex_die "changing the spec failed."
  xp_spark_start true || ex_die "the bars stream didn't start."
  first_driver="$(driver)"
  sleep $(( 2 * delay / 10 + 60 )) # until the first events leave the state
  samples=()
  for _ in 1 2 3 4 5 6; do samples+=("$(state)"); sleep 10; done
  xp_value "$name" "$(printf '%s\n' "${samples[@]}" | jq -sc '{rows: (map(.rows) | add / length | round), bytes: (map(.bytes) | add / length | round),
    kept: ((.[-1].rows - .[0].rows) / (.[-1].input - .[0].input) | . * 100 | round / 100), samples: map(.rows)}')"
  xp_value "${name}_drivers" "$(jq -cn --arg a "$first_driver" --arg b "$(driver)" '[$a, $b] | unique')"
  xp_spark_stop || ex_die "the bars stream didn't stop."
done
xp_step "Done"

xp_jq '. as $e | "| Watermark | Rows of state | Memory | Over the last minute |", "|---|---|---|---|",
  (("short", "long") as $a | $e[$a] | "| \($a) | \(.rows) | \(.bytes / 1024 | round) KiB | \(.samples | map(tostring) | join(", ")) |")' | xp_observe

xp_check "a longer watermark keeps more state (at least 4 times the rows)" '.long.rows > 4 * .short.rows' '"\(.short.rows) and \(.long.rows) rows"'
xp_check "both have levelled off: of the rows that arrive in a minute, less than a quarter add to the state" '[.short, .long] | all(.kept < 0.25)' '[.short, .long] | map(.kept)'
xp_check "one driver ran each stream from start to end" '[.short_drivers, .long_drivers] | all(length == 1)' '[.short_drivers, .long_drivers]'

xp_why "Why do rows and not bytes follow the delay so clearly? What happens to this state at a restart, and where does it live between two micro-batches?"
xp_takeaway "state size ≈ key rate × time to live: estimate it before choosing a window or a watermark, and never run a stateful operator without one."
xp_finish
