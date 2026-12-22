#!/usr/bin/env bash
# G4: more consumers than partitions: the extra ones sit idle, until they are needed.
#
# 8 consumers on a 6-partition topic; then one of the six working ones stops.
#
# Usage: experiments/G4.sh [--count 24000] [--delay-ms 5] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=24000 DELAY_MS=5
xp_options "COUNT DELAY_MS" "$@"

xp_begin G4 "more consumers than partitions"
xp_book "ch. 4 (consumers and consumer groups)"
xp_predict "A partition has one owner per group, so 6 partitions feed at most 6 consumers. Two of the 8 members are in the group, heartbeat, and process nothing. When a working one stops, an idle one takes over its partition within a rebalance round: spare members are hot standbys, not capacity."
xp_param "Backlog" "$COUNT events, 6 partitions, $DELAY_MS ms per record"
xp_param "Consumers" "lab-consumer-0 … -7, cooperative-sticky"

xp_idle 0 1 2 3 4 5 6 7
xp_topic "" 6; TOPIC="$XP_TOPIC"
xp_step "Publish $COUNT events into $TOPIC"
xp_publish "" "$TOPIC" "$COUNT" '{"seed":42}'

GROUP="ex11.lab-consumer.$XP_SLUG"
xp_clock
xp_step "Start 8 consumers"
for n in 0 1 2 3 4 5 6 7; do
  xp_consumer "$n" "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS}" || ex_die "starting lab-consumer-$n failed."
done
MEMBERS='{members: (.group.members | length), owners: ([.group.members[] | select((.assignment | length) > 0) | {key: .client_id, value: [.assignment[].partition]}] | from_entries),
  idle: [.group.members[] | select((.assignment | length) == 0) | .client_id]}'
deadline=$((SECONDS + 120))
until xp_group "$GROUP" "$MEMBERS" >"$XP_JAR/members.json" 2>/dev/null && jq -e '.members == 8 and (.owners | length) == 6' "$XP_JAR/members.json" >/dev/null; do
  (( SECONDS < deadline )) || ex_die "the 8 members didn't settle: $(cat "$XP_JAR/members.json")"
  sleep 1
done
xp_value with_8 "$(cat "$XP_JAR/members.json")"
victim="$(xp_jq '.with_8.owners | keys[0]')"
xp_step "8 members, 6 with a partition; stop $victim"
xp_consumer "${victim##*-}" '{"state":"stopped"}' || ex_die "stopping $victim failed."
deadline=$((SECONDS + 60))
until xp_group "$GROUP" "$MEMBERS" >"$XP_JAR/members.json" 2>/dev/null && jq -e '.members == 7 and (.owners | length) == 6' "$XP_JAR/members.json" >/dev/null; do
  (( SECONDS < deadline )) || ex_die "no idle member took over: $(cat "$XP_JAR/members.json")"
  sleep 1
done
xp_value with_7 "$(cat "$XP_JAR/members.json")"
xp_step "An idle member took over"
xp_drain "$GROUP" "$TOPIC" || ex_die "the backlog didn't drain."
xp_value evidence "$(xp_evidence "$GROUP" "$TOPIC" | jq -c '.evidence | {duplicates, gaps, covered, processed_by: ([.partitions[].processed_by | keys[]] | unique),
  handover_s: ([.partitions[].moves[] | select(.released_by == "stopped" and .from != .to) | .seconds] | max)}')"

xp_jq '. as $e | "| | Members | With a partition | Idle |", "|---|---|---|---|",
  (("with_8", "with_7") as $k | $e[$k] | "| \($k | ltrimstr("with_")) consumers | \(.members) | \(.owners | keys | map(ltrimstr("lab-consumer-")) | join(", ")) | \(.idle | map(ltrimstr("lab-consumer-")) | join(", ")) |")' | xp_observe

xp_check "2 of 8 members have no partition" '.with_8.idle | length == 2' '.with_8.idle'
xp_check "after a stop, one of the idle members owns the partition" \
  '(.with_8.idle - .with_7.idle) as $new | ($new | length) >= 1 and (.with_7.owners | has($new[0]))' '"\(.with_8.idle - .with_7.idle) took over in \(.evidence.handover_s) s"'
xp_check "nothing is skipped" '.evidence.gaps == 0 and .evidence.covered == '"$COUNT" '.evidence | {gaps, duplicates}'

xp_why "What do the idle members still cost the group? When is a spare member worth it?"
xp_takeaway "the partition count is the ceiling of a group's parallelism: choose it from the target throughput divided by one consumer's; cap an autoscaler (KEDA) at the partition count."
xp_finish
