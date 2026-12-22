#!/usr/bin/env bash
# B4: a slow destination: the sink pauses its partitions instead of filling its memory.
#
# lake-sink's uploads get 5 s slower and its queue holds 2 batches: when the queue
# is full it pauses its partitions, keeps polling, and stays in its group.
#
# Usage: experiments/B4.sh [--slow-s 90]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
SLOW_S=90
xp_options "SLOW_S" "$@"

xp_begin B4 "a sink that pauses"
xp_book "ch. 4 (pause and resume, the poll loop)"
xp_predict "Six partitions close a batch every 10 s of record time, and each upload takes 5 s: 30 s of work every 10 s. The queue fills, the sink calls pause(), and the backlog stays in Kafka as lag, not in the sink's memory. It keeps polling, so it keeps its partitions. Once the uploads are fast again the lag drains."
xp_param "Sink" "\`rotate_s\` 10, \`upload_delay_ms\` 5000, \`upload_queue\` 2 for $SLOW_S s"
xp_param "Load" "the live stream"

GROUP=ex11.lake-sink
sample() { # {lag, members, backpressure, paused, rebalances}
  jq -cn --argjson g "$(xp_group "$GROUP" '{lag: .total_lag, members: [.group.members[].client_id], left: ([.partitions[] | .log_end - (.committed // 0)] | add)}')" \
    --argjson c "$(xp_comp lake-sink '.instances[0].consumer | {backpressure, paused}')" '$g + $c'
}
xp_market_day $(( SLOW_S + 720 ))
xp_step "Let lake-sink rotate every 10 s of record time"
xp_sink_rotation 10 || ex_die "the open batches didn't close."
xp_set lake-sink '{"upload_delay_ms":0,"upload_queue":4}'
sleep 15
xp_value before "$(sample)"
xp_clock
xp_lag_start "$GROUP" "$XP_BASE.csv"
xp_step "Slow uploads: 5 s each, a queue of 2"
xp_patch lake-sink '{"upload_delay_ms":5000,"upload_queue":2}' || ex_die "changing lake-sink failed."
xp_comp_until lake-sink 90 '.instances[0].consumer.backpressure' || ex_die "the sink never paused for backpressure."
xp_step "The queue is full: the sink paused its partitions"
xp_value paused "$(sample)"
sleep "$SLOW_S"
xp_value slow "$(sample)"
xp_step "Fast uploads again"
xp_patch lake-sink '{"upload_delay_ms":0,"upload_queue":4}' || ex_die "changing lake-sink failed."
deadline=$((SECONDS + 180))
until xp_value after "$(sample)" && [[ "$(xp_jq '.after.left < .slow.left / 2 and (.after.backpressure | not)')" == true ]]; do
  (( SECONDS < deadline )) || break
  sleep 3
done
xp_step "Caught up"
xp_lag_stop
xp_value coverage "$(xp_get "/lake/coverage?topic=$XP_TRADES" '{clean}' || echo '{"clean":false}')"
{
  xp_jq '. as $e | "| | Lag | Backpressure | Members |", "|---|---|---|---|",
    (("before", "paused", "slow", "after") as $s | $e[$s] | "| \($s) | \(.left) | \(.backpressure) | \(.members | join(", ")) |")'
  echo
  xp_lag_table "$XP_BASE.csv"
} | xp_observe

xp_check "the lag grows while the destination is slow" '.slow.left > 2 * .before.left' '"\(.before.left) → \(.slow.left)"'
xp_check "the sink stays in its group: no rebalance" '[.before, .paused, .slow, .after] | map(.members) | unique | length == 1' '.after.members'
xp_check "the lag drains once the uploads are fast" '.after.left < .slow.left / 2' '"\(.slow.left) → \(.after.left)"'
xp_check "the lake is complete: no gap, no overlap" '.coverage.clean' '.coverage.clean'

xp_why "What would have happened if the sink had blocked in its upload instead of pausing (see B7)? Why is lag a better place for a backlog than the heap?"
xp_takeaway "bound every queue between poll() and the destination, pause() when it is full, and never stop polling."
xp_finish
