#!/usr/bin/env bash
# O3: three ways to see that a consumer is behind, and what each one means.
#
# A consumer at half the producer's speed, then paused: its lag from the Admin API
# (the console), from Kafka Exporter (Prometheus), and in seconds from the age of
# its next record. For contrast, the auditor's end-to-end latency on the live topic.
#
# Usage: experiments/O3.sh [--pace 200] [--delay-ms 10] [--for-s 60] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
PACE=200 DELAY_MS=10 FOR_S=60
xp_options "PACE DELAY_MS FOR_S" "$@"

xp_begin O3 "measuring lag"
xp_book "ch. 13 (lag monitoring, end-to-end monitoring)"
xp_predict "Lag is log end − committed offset, whoever computes it. The Admin API gives it now; Kafka Exporter gives the same number, one scrape late, so the two agree exactly only when nothing moves. In seconds it is the age of the next unread record, about lag ÷ production rate. A healthy consumer still has some lag (what it hasn't committed yet), while its latency is low: lag isn't latency."
xp_param "Producer" "$PACE events/s for $FOR_S s"
xp_param "Consumer" "lab-consumer-0, $DELAY_MS ms per record (≈ $((1000 / DELAY_MS))/s), auto-commit every 1 s; paused at the end"

xp_idle 0
xp_market_day $(( FOR_S + 180 )) # the live topic is the contrast
xp_topic "" 3; TOPIC="$XP_TOPIC"
GROUP="ex11.lab-consumer.$XP_SLUG"
xp_consumer 0 "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\",\"processing_delay_ms\":$DELAY_MS,\"auto_commit_ms\":1000}" || ex_die "starting lab-consumer-0 failed."
xp_members "$GROUP" 1 || ex_die "lab-consumer-0 got no partitions."
latency() { xp_get /auditor/report ".topics[\"$XP_TRADES\"].latency | {count, buckets}"; }
xp_value latency_from "$(latency)"
xp_step "The consumer waits; produce $PACE/s for $FOR_S s"
xp_publish_start "" "$TOPIC" $((PACE * FOR_S)) "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":50}"
sleep $(( FOR_S - 8 ))
# While both move, on the partition that is furthest behind: the age of its next
# record, against its lag divided by the rate at which records arrive there.
xp_group "$GROUP" '[.partitions[] | select(.committed != null and .lag > 0)] | max_by(.lag) | {partition, committed, lag, log_end}' >"$XP_JAR/moving.json" \
  || ex_die "the consumer isn't behind."
timestamp() { xp_get "/topics/$TOPIC/messages?partition=$1&offset=$2&limit=1" '.records[0].timestamp'; }
read -r p next end < <(jq -r '"\(.partition) \(.committed) \(.log_end)"' "$XP_JAR/moving.json")
xp_value moving "$(jq -c --argjson first "$(timestamp "$p" 0)" --argjson next "$(timestamp "$p" "$next")" --argjson newest "$(timestamp "$p" $((end - 1)))" "$XP_JQ"'
  . + {rate_per_s: (.log_end / (($newest - $first) / 1000) | r1), age_s: (($newest - $next) / 1000 | r1)} | . + {lag_over_rate_s: (.lag / .rate_per_s | r1)}' "$XP_JAR/moving.json")"
xp_step "Behind by $(xp_jq '.moving | "\(.lag) records on partition \(.partition)"')"
xp_run_wait "$XP_SLUG" 120 >/dev/null || ex_die "the run didn't finish."
xp_consumer 0 '{"state":"paused"}' || ex_die "pausing lab-consumer-0 failed."
xp_step "Paused: nothing moves; wait for two scrapes of Kafka Exporter"
sleep 100
xp_value paused "$(xp_get "/groups/$GROUP" '{admin: ([.partitions[] | {key: (.partition | tostring), value: .lag}] | from_entries),
  exporter: ([.history.partitions[] | {key: (.partition | tostring), value: (.points | last | last | tonumber)}] | from_entries)}')"
xp_value latency_to "$(latency)"
# Of the trades of this run only: the auditor's histogram counts since it started, restarts of others included.
xp_value auditor "$(xp_jq '. as $e | [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300] as $le | (.latency_to.count - .latency_from.count) as $n
  | def q($q): if $n <= 0 then null else first((range($le | length) | select($e.latency_to.buckets[.] - $e.latency_from.buckets[.] >= $q * $n) | $le[.]), null) end;
  {trades: $n, p50_s: q(0.5), p99_s: q(0.99)} | tojson')"
xp_value lake_sink "$(xp_group ex11.lake-sink '{lag: ([.partitions[] | .log_end - (.committed // 0)] | add)}')"

xp_jq '"| Source | While it fell behind | Paused |", "|---|---|---|",
  "| Admin API (console) | \(.moving.lag) records on partition \(.moving.partition) | \(.paused.admin | tojson) |",
  "| Kafka Exporter (Prometheus) | one scrape late | \(.paused.exporter | tojson) |",
  "| Age of the next record | \(.moving.age_s) s; lag ÷ rate = \(.moving.lag_over_rate_s) s | – |",
  "", "The live topic at the same time: the auditor reads a trade \(.auditor.p50_s) s (p50) after it was produced, while lake-sink, which is healthy, shows a lag of \(.lake_sink.lag) records: its open batches."' | xp_observe

xp_check "the consumer fell behind" '.moving.lag > 100' '.moving.lag'
xp_check "at rest the Admin API and Kafka Exporter give the same lag on every partition" '(.paused.admin | length) == 3 and .paused.admin == .paused.exporter' '.paused'
xp_check "the age of the next record is about lag ÷ rate (within a quarter or 3 s)" \
  '.moving | .age_s != null and ((.age_s - .lag_over_rate_s) | fabs) <= ([3, .lag_over_rate_s / 4] | max)' '.moving | "\(.age_s) s and \(.lag_over_rate_s) s"'
xp_check "lag isn't latency: the auditor is seconds behind at most, next to a sink with hundreds of uncommitted records" \
  '.auditor.p99_s != null and .auditor.p99_s <= 5 and .lake_sink.lag > 100' '{auditor_p99_s: .auditor.p99_s, sink_lag: .lake_sink.lag}'

xp_why "Which of the three would you alert on for a service with a freshness target of 10 s? Which one works for a consumer that never commits (the auditor, Spark)?"
xp_takeaway "alert on lag in time, not in records, and on its trend; for consumers that commit rarely or never, measure freshness at the output."
xp_finish
