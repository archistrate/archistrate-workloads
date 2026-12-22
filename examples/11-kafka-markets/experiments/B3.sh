#!/usr/bin/env bash
# B3: the producer's buffer is full: block the source, or drop records.
#
# Under B2's quota, a run at a fixed pace with a small buffer
# (queue.buffering.max.kbytes) meets QUEUE_FULL. Once it waits for room, once it
# drops the record and goes on.
#
# Usage: experiments/B3.sh [--count 40000] [--pace 4000] [--buffer-kb 512] [--bytes-per-s 40000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=40000 PACE=4000 BUFFER_KB=512 BYTES_PER_S=40000
xp_options "COUNT PACE BUFFER_KB BYTES_PER_S" "$@"

xp_begin B3 "a full producer buffer"
xp_book "ch. 3 (buffer.memory, max.block.ms, linger.ms)"
xp_predict "The broker takes less than the source makes, so the buffer fills within seconds and produce() fails with QUEUE_FULL. Blocking pushes the pressure back to the source: every record arrives, the run falls behind its pace. Dropping keeps the pace: the run ends on time, with records missing. There is no third option, only a bigger buffer that postpones the choice."
xp_param "Runs" "$COUNT events at $PACE/s (≈ $((COUNT / PACE)) s), \`buffer_kb\` $BUFFER_KB; \`on_full\` block and drop"
xp_param "Quota" "\`producerByteRate\` $BYTES_PER_S bytes/s per broker (B2)"

xp_topic "" 6 2; TOPIC="$XP_TOPIC"
xp_set market-sim '{"running":false}'
xp_defer xp_quota null
xp_step "Set the quota"
xp_quota "$BYTES_PER_S" || ex_die "setting the quota failed."
sleep 5
for mode in block drop; do
  xp_step "on_full: $mode"
  xp_publish "-$mode" "$TOPIC" "$COUNT" "{\"seed\":42,\"pace\":$PACE,\"buffer_kb\":$BUFFER_KB,\"on_full\":\"$mode\"}" 600
  xp_value "$mode" "$XP_RUN_STATE"
  sleep 12 # the quota's window empties
done
xp_step "Done"

xp_jq '. as $e | "| on_full | Seconds | Delivered | Dropped | QUEUE_FULL | Blocked |", "|---|---|---|---|---|---|",
  (("block", "drop") as $a | $e[$a] | "| \($a) | \(.producer.seconds) | \(.delivered) | \(.dropped // 0) | \(.producer.queue_full) records | \(.producer.blocked_ms / 1000) s |")' | xp_observe

IDEAL="$((COUNT / PACE))"
xp_check "both runs meet a full buffer" '[.block, .drop] | all(.producer.queue_full > 0)' '[.block, .drop] | map(.producer.queue_full)'
xp_check "block: every record arrives, late" ".block | .delivered == .count and (.dropped // 0) == 0 and .producer.blocked_ms > 0 and .producer.seconds > $IDEAL * 1.3" \
  '.block | "\(.delivered) in \(.producer.seconds) s"'
xp_check "drop: records are missing, and each one is counted" '.drop | .dropped > 0 and .delivered + .dropped == .count' '.drop | {delivered, dropped}'
xp_check "drop: the source keeps its pace (the end waits only for the buffer to empty)" '.drop.producer.seconds < .block.producer.seconds' '[.block, .drop] | map(.producer.seconds)'

xp_why "Which of the two is right for a market-data feed, for an order, for a log shipper? In Java the wait is max.block.ms, then an exception: which of the two is that?"
xp_takeaway "decide on purpose what a producer does when Kafka is slower than its source, and count drops; the default buffers (32 MiB in Java, 1 GiB in librdkafka) hide the question until an outage."
xp_finish
