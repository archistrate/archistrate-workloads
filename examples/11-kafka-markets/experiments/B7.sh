#!/usr/bin/env bash
# B7: a consumer slower than max.poll.interval.ms is evicted, rejoins, and never gets anywhere.
#
# Two consumers take 500 records of 20 ms between two polls: 10 s of work against
# max.poll.interval.ms = 6 s. After a while the only change is max_poll_records = 100.
#
# Usage: experiments/B7.sh [--count 4000] [--loop-s 60] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=4000 LOOP_S=60
xp_options "COUNT LOOP_S" "$@"

xp_begin B7 "evicted for not polling"
xp_book "ch. 4 (max.poll.interval.ms, max.poll.records, the poll loop)"
xp_predict "Heartbeats come from a background thread, so a slow member looks alive; max.poll.interval.ms catches it instead. It is evicted in the middle of its batch, its partitions move to a member with the same problem, and its commit after the batch is refused. The group works all the time and commits next to nothing: the same records again and again. Fewer records per poll ends the loop; the processing doesn't have to be any faster."
xp_param "Backlog" "$COUNT events, 6 partitions, 20 ms per record, \`commit: after\`"
xp_param "Before" "\`max_poll_records\` 500 (10 s per poll), max.poll.interval.ms 6000, session.timeout.ms 6000"
xp_param "After $LOOP_S s" "\`max_poll_records\` 100 (2 s per poll), nothing else"

xp_idle 0 1
xp_topic "" 6; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

GROUP="ex11.lab-consumer.$XP_SLUG"
spec="{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":20,\"commit\":\"after\",\"max_poll_records\":500,\"max_poll_interval_ms\":6000,\"session_timeout_ms\":6000}"
xp_clock
xp_lag_start "$GROUP" "$XP_BASE.csv"
xp_step "Start lab-consumer-0 and -1 with 500 records per poll"
xp_consumer 0 "$spec" && xp_consumer 1 "$spec" || ex_die "starting the consumers failed."
sleep "$LOOP_S"
xp_value left_after_loop "$(xp_left "$GROUP" "$TOPIC")"
xp_step "max_poll_records 100"
xp_mark "B7: fixed"
xp_consumer 0 '{"max_poll_records":100}' && xp_consumer 1 '{"max_poll_records":100}' || ex_die "changing the consumers failed."
xp_drain "$GROUP" "$TOPIC" 300 || ex_die "the topic didn't drain after the fix."
xp_lag_stop
xp_step "Drained"

xp_value evidence "$(xp_evidence "$GROUP" "$TOPIC" | jq -c '.evidence | {processed: .records, covered, duplicates, gaps}')"
# The batch in progress at the fix still runs into its eviction: count from 15 s after it.
xp_value evictions "$(xp_events "$GROUP" lost,poll-error,commit-error,marker | jq -c "$XP_JQ"'
  ([.[] | select(.kind == "marker" and .details.label == "B7: fixed") | .at] | last | ms) as $fix
  | def evicted: select(.kind == "lost" or (.kind == "poll-error" and (.details.error | test("poll interval|MAXPOLL|MaxPoll"; "i"))));
  {before: ([.[] | evicted | select((.at | ms) < $fix)] | length), after: ([.[] | evicted | select((.at | ms) > $fix + 15000)] | length),
   commits_refused: ([.[] | select(.kind == "commit-error")] | length)}')"
{
  xp_jq '"\(.evidence.processed) records processed for \(.evidence.covered) in the topic: \(.evidence.duplicates) of them again. Evictions: \(.evictions.before) before the change, \(.evictions.after) after it settled; \(.evictions.commits_refused) commits refused."'
  echo
  xp_lag_table "$XP_BASE.csv"
} | xp_observe

xp_check "members are evicted over and over" '.evictions.before >= 4' '.evictions.before'
xp_check "a minute of work commits less than a tenth of the backlog" ".left_after_loop >= $COUNT * 0.9" "\"\(.left_after_loop) of $COUNT left\""
xp_check "their commits are refused" '.evictions.commits_refused >= 2' '.evictions.commits_refused'
xp_check "the work is repeated" ".evidence.duplicates > 500" '.evidence.duplicates'
xp_check "fewer records per poll ends it" '.evictions.after == 0' '.evictions.after'
xp_check "nothing is skipped" '.evidence.gaps == 0 and .evidence.covered == '"$COUNT" '.evidence.gaps'

xp_why "A dashboard would show busy consumers, no crash, and flat lag: which metric gives this away? When is raising max.poll.interval.ms the better fix?"
xp_takeaway "records per poll × worst-case time per record must stay well under max.poll.interval.ms; slow work belongs behind pause() (B4), not in the poll loop."
xp_finish
