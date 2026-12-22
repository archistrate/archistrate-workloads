#!/usr/bin/env bash
# B1: a 10x burst: lag grows at (produced - consumed) and drains at (consumed - produced).
#
# A steady run and a 30-second burst go into one topic, and one consumer that is
# faster than the steady rate and slower than the burst reads it.
#
# Usage: experiments/B1.sh [--steady 100] [--burst 900] [--burst-s 30] [--delay-ms 2] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
STEADY=100 BURST=900 BURST_S=30 DELAY_MS=2
xp_options "STEADY BURST BURST_S DELAY_MS" "$@"

xp_begin B1 "a burst"
xp_book "ch. 4 (consumer lag, scaling consumers)"
xp_predict "The consumer handles about C = $((1000 / DELAY_MS)) records/s. At $STEADY/s it keeps up. During the burst the lag grows at $STEADY + $BURST − C per second, then it drains at C − $STEADY. The two slopes add up to the burst's rate, whatever C is. Nothing is lost: the topic is the buffer."
xp_param "Producers" "$STEADY events/s throughout; $BURST/s more for $BURST_S s, once the consumer keeps up"
xp_param "Consumer" "lab-consumer-0, $DELAY_MS ms per record, auto-commit every 1 s"

xp_idle 0
xp_topic "" 6; TOPIC="$XP_TOPIC"
GROUP="ex11.lab-consumer.$XP_SLUG"
XP_LAG_EVERY=1
xp_clock
xp_step "Start the steady run ($STEADY/s) and the consumer"
steady_count=$(( STEADY * (20 + BURST_S * 6) ))
xp_publish_start -steady "$TOPIC" "$steady_count" "{\"seed\":42,\"pace\":$STEADY,\"linger_ms\":50}"
xp_consumer 0 "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,\"auto_commit_ms\":1000}" \
  || ex_die "starting lab-consumer-0 failed."
xp_members "$GROUP" 1 || ex_die "the consumer got no partitions."
xp_lag_start "$GROUP" "$XP_BASE.csv"
sleep 12
xp_step "Burst: $((BURST * BURST_S)) events at $BURST/s"
burst_from="$(xp_t)"
xp_publish -burst "$TOPIC" $((BURST * BURST_S)) "{\"seed\":7,\"pace\":$BURST,\"linger_ms\":50}"
burst_to="$(xp_t)"
xp_step "The burst is over"
xp_run_wait "$XP_SLUG-steady" 600 >/dev/null || ex_die "the steady run didn't finish."
xp_drain "$GROUP" "$TOPIC" || ex_die "the topic didn't drain."
xp_lag_stop
xp_step "Drained"

# Total lag per sample, and least-squares slopes of the growth and of the drain.
xp_value lag "$(awk -F, 'NR > 1 { if (!($1 in s)) o[++n] = $1; s[$1] += $3 } END { printf "["; for (i = 1; i <= n; i++) printf "%s[%s,%d]", (i > 1 ? "," : ""), o[i], s[o[i]]; print "]" }' "$XP_BASE.csv")"
xp_value slopes "$(xp_jq ".lag" | jq -c --argjson from "$burst_from" --argjson to "$burst_to" --argjson steady "$STEADY" '
  def slope: length as $n | (map(.[0]) | add / $n) as $x | (map(.[1]) | add / $n) as $y
    | (map((.[0] - $x) * (.[1] - $y)) | add) / (map((.[0] - $x) * (.[0] - $x)) | add);
  . as $all | (max_by(.[1])) as $peak
  | [$all[] | select(.[0] >= $from + 4 and .[0] <= $peak[0] - 1)] as $up
  | [$all[] | select(.[0] >= $peak[0] + 3 and .[1] > $peak[1] * 0.1)] as $down
  | {peak: $peak[1], peak_at_s: $peak[0], before: ([$all[] | select(.[0] < $from and .[0] > $from - 5) | .[1]] | max // 0), end: $all[-1][1],
     growth_per_s: ($up | slope | round), drain_per_s: (0 - ($down | slope) | round)}
  | . + {consumed_per_s: (.drain_per_s + $steady)}')"
{ xp_jq '"Total lag: `" + "LAG" + "`"' | sed "s/LAG/$(xp_sparkline "$(xp_jq '[.lag[] | .[1]] | map(tostring) | join(" ")')")/"; echo; xp_lag_table "$XP_BASE.csv"; } | xp_observe

xp_check "before the burst the consumer keeps up (lag under 3 s of the steady rate)" ".slopes.before <= $STEADY * 3" '.slopes.before'
xp_check "growth + drain = the burst's rate, within 20%" ".slopes | (.growth_per_s + .drain_per_s) / $BURST | . > 0.8 and . < 1.2" \
  '.slopes | "\(.growth_per_s) + \(.drain_per_s) = \(.growth_per_s + .drain_per_s) records/s"'
xp_check "the lag peaks when the burst ends" ".slopes.peak_at_s - $burst_to | . > -6 and . < 6" "\"peak \(.slopes.peak) at \(.slopes.peak_at_s) s; the burst ended at $burst_to s\""
xp_check "it drains to zero" '.slopes.end == 0' '.slopes.end'

xp_why "How long did the drain take per second of burst, and what would halve it? What does the lag in *seconds* look like next to the lag in records?"
xp_takeaway "capacity planning is about the drain, not the average: recovery time = backlog ÷ (consumer − producer) rate; retention has to cover it."
xp_finish
