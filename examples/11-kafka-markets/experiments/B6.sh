#!/usr/bin/env bash
# B6: linger.ms trades latency for bytes.
#
# The same events at the same pace with linger.ms 0 and 1000. The producer's own
# statistics give the records per batch, the bytes on the wire and the time a
# record waits; the topic's size on disk comes from Prometheus.
#
# Usage: experiments/B6.sh [--count 6000] [--pace 100] [--linger-ms 1000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=6000 PACE=100 LINGER_MS=1000
xp_options "COUNT PACE LINGER_MS" "$@"

xp_begin B6 "linger.ms: latency for bytes"
xp_book "ch. 3 (linger.ms, batch.size, compression.type)"
xp_predict "At $PACE events/s over 6 partitions a partition gets about $((PACE / 6)) records a second. Without a linger most batches hold one record, and zstd has nothing to compress against: about 400 bytes per event with headers. With $LINGER_MS ms a batch holds ~$((PACE * LINGER_MS / 6000)) records and a record costs a fraction of that. The price is up to $LINGER_MS ms of waiting in the producer."
xp_param "Runs" "$COUNT events at $PACE/s, 6 partitions, zstd; \`linger_ms\` 0 and $LINGER_MS"

for arm in "none 0" "linger $LINGER_MS"; do
  name="${arm% *}" ms="${arm#* }"
  xp_topic "-$name" 6
  xp_step "linger.ms $ms: publish into $XP_TOPIC"
  xp_publish "-$name" "$XP_TOPIC" "$COUNT" "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":$ms}" 600
  xp_value "$name" "$(jq -c --arg t "$XP_TOPIC" '. + {topic: $t, bytes_per_event: (.producer.sent_bytes / .count | round)}' <<<"$XP_RUN_STATE")"
done
# Two scrapes later (30 s apart). The live topic tells whether there is a Prometheus at all.
sleep 65
xp_value prometheus "$(xp_get "/topics/$XP_TRADES" '[.partitions[].size_bytes] | any(. != null) | tojson')"
for name in none linger; do
  xp_value "disk_$name" "$(xp_get "/topics/$(xp_jq ".$name.topic")" '[.partitions[].size_bytes] | if all(. != null) then add else null end | {bytes: .}')"
done
xp_step "Done"

xp_jq '. as $e | "| linger.ms | Records per batch | Bytes sent per event | On disk per event | Mean wait in the producer | Longest |", "|---|---|---|---|---|---|",
  (("none", "linger") as $a | $e[$a] | "| \($a) | \(.producer.records_per_batch) | \(.bytes_per_event) | \(($e["disk_\($a)"].bytes // null) as $b | if $b then ($b / .count | round) else "–" end) | \(.producer.queue_ms_avg | round) ms | \(.producer.queue_ms_max | round) ms |")' | xp_observe

xp_check "a linger fills the batches" '.linger.producer.records_per_batch > 4 * .none.producer.records_per_batch' '[.none, .linger] | map(.producer.records_per_batch)'
xp_check "an event costs less than half the bytes" '.linger.bytes_per_event < .none.bytes_per_event / 2' '[.none, .linger] | map(.bytes_per_event)'
xp_check "a record waits longer in the producer, by up to the linger" \
  "(.linger.producer.queue_ms_avg - .none.producer.queue_ms_avg) as \$d | \$d > $LINGER_MS * 0.25 and \$d < $LINGER_MS * 1.3" '[.none, .linger] | map(.producer.queue_ms_avg | round)'
xp_check "the disk agrees (skipped without Prometheus)" '(.prometheus | not) or (.disk_linger.bytes != null and .disk_none.bytes != null and .disk_linger.bytes < .disk_none.bytes / 2)' '[.disk_none.bytes, .disk_linger.bytes]'

xp_why "Why does the linger matter less at 100 times the rate? Which other setting ends a batch?"
xp_takeaway "a few milliseconds of linger cost nothing at high rates and save most of the network and disk at low ones; Kafka 4.0 made 5 ms the Java default (librdkafka has had 5 ms since 1.x)."
xp_finish
