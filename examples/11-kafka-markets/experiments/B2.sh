#!/usr/bin/env bash
# B2: a client quota throttles a producer without a single error.
#
# The same run twice, without and with a producer byte-rate quota on market-sim's
# user (KafkaUser spec.quotas, applied by the User Operator). The continuous stream
# shares the principal, so it stops for the experiment.
#
# Usage: experiments/B2.sh [--count 60000] [--bytes-per-s 40000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=60000 BYTES_PER_S=40000
xp_options "COUNT BYTES_PER_S" "$@"

xp_begin B2 "a producer quota"
xp_book "ch. 3 (quotas and throttling), ch. 12 (changing quotas)"
xp_predict "Over quota, a broker accepts the batch, then answers late and mutes the connection for the time it takes to get back under the rate. The client sees no error: only a throttle time in the response, a slower run, and records waiting longer in its own buffer."
xp_param "Runs" "$COUNT events, 6 partitions, pace max, \`idempotent\`"
xp_param "Quota" "\`producerByteRate\` $BYTES_PER_S bytes/s, per broker, for the user of market-sim"

xp_topic "" 6 2; TOPIC="$XP_TOPIC"
xp_set market-sim '{"running":false}'
xp_step "Run without a quota"
xp_publish -free "$TOPIC" "$COUNT" '{"seed":42}'
xp_value free "$XP_RUN_STATE"
xp_defer xp_quota null
xp_step "Set the quota"
xp_quota "$BYTES_PER_S" || ex_die "setting the quota failed."
sleep 5 # the brokers read it from the metadata log
xp_step "Run with the quota"
xp_publish -quota "$TOPIC" "$COUNT" '{"seed":42}' 600
xp_value quota "$XP_RUN_STATE"
xp_step "Done"

xp_jq '. as $e | "| | Seconds | Delivered | Longest throttle | Mean wait in the producer | Sent |", "|---|---|---|---|---|---|",
  (("free", "quota") as $a | $e[$a] | "| \($a) | \(.producer.seconds) | \(.delivered) of \(.count) | \(.producer.throttle_ms_max) ms | \(.producer.queue_ms_avg | round) ms | \(.producer.sent_bytes / 1024 | round) KiB |")' | xp_observe

xp_check "both runs deliver every record, without an error" '[.free, .quota] | all(.phase == "done" and .delivered == .count)' '[.free, .quota] | map(.delivered)'
xp_check "only the run under the quota is throttled" '.free.producer.throttle_ms_max == 0 and .quota.producer.throttle_ms_max > 0' '[.free, .quota] | map(.producer.throttle_ms_max)'
xp_check "it takes at least twice as long" '.quota.producer.seconds >= 2 * .free.producer.seconds' '[.free, .quota] | map(.producer.seconds)'
xp_check "the records wait longer in the producer instead" '.quota.producer.queue_ms_avg > .free.producer.queue_ms_avg' '[.free, .quota] | map(.producer.queue_ms_avg)'

xp_why "The application saw nothing but time. Where did the backlog live during the run, and what happens when that place is full (B3)?"
xp_takeaway "quotas protect a shared cluster from one tenant; alert on throttle time (produce-throttle-time-avg), because errors never show it."
xp_finish
