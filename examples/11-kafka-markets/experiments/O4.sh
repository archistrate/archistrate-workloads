#!/usr/bin/env bash
# O4: the broker that leads a partition goes away: cleanly, then by a crash.
#
# `stop` is what a rolling update does (SIGTERM), `crash` is a SIGKILL to the JVM. Each
# time, a producer with retries writes N events, a consumer reads them, and a probe
# writes to every partition five times a second without retries: it shows the outage
# that the retries hide.
#
# STOPS BROKERS OF THE SHARED CLUSTER: needs EX11_DISRUPTIVE=1.
#
# Usage: EX11_DISRUPTIVE=1 experiments/O4.sh [--pace 300] [--for-s 60] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"
PACE=300 FOR_S=60
xp_options "PACE FOR_S" "$@"
xp_disruptive

xp_begin O4 "losing the leader of a partition"
xp_book "ch. 6 (the controller, replication, leader election), ch. 7 (replication and acks)"
xp_predict "Stopped cleanly, a broker first asks the controller to move its leaderships: the pause is a metadata refresh, not an outage. A crash can't ask. The controller notices when the heartbeats have been missing for broker.session.timeout.ms (9 s), and only then elects new leaders. Until then nobody can write to the partitions it led. With acks=all nobody can write to the others either: the dead broker is still in their ISR, and all of the ISR has to acknowledge. The high watermark stands still for the same reason, so consumers stall on every partition. That part ends with whichever comes first: the controller takes the broker out of the ISRs, or its restarted process follows the leaders again, which it does before the controller has let it back in. A producer with retries sees latency, not errors, and loses and duplicates nothing."
xp_param "Fault" "the leader of one partition (not the active controller, not the group's coordinator): SIGTERM, then in a second round SIGKILL"
xp_param "Producer" "$PACE events/s for $FOR_S s, idempotent, acks=all"
xp_param "Probe" "every partition, every 200 ms, no retries, 2 s timeout, with acks=all and with acks=1"
xp_param "Consumer" "lab-consumer-0 on all 3 partitions"

xp_brokers_begin
xp_idle 0
COUNT=$((PACE * FOR_S))
for arm in stop crash; do
  xp_topic "-$arm" 3 2; TOPIC="$XP_TOPIC"
  xp_topic "-$arm-probe" 3; PROBE="$XP_TOPIC"
  GROUP="ex11.lab-consumer.$XP_SLUG-$arm"
  xp_consumer 0 "{\"state\":\"running\",\"topic\":\"$TOPIC\",\"group\":\"$GROUP\"}" || ex_die "starting lab-consumer-0 failed."
  xp_members "$GROUP" 1 || ex_die "lab-consumer-0 got no partitions."
  victim="$(xp_victim "$TOPIC" "$GROUP")" || ex_die "no leader is free of other duties: run it again."
  leaders="$(xp_leaders "$TOPIC")" probed="$(xp_leaders "$PROBE")"
  process="$(xp_broker_process "$victim")"
  xp_step "$arm: produce $PACE/s, consume and probe; broker $victim leads partition $(jq -r --argjson v "$victim" '[.[] | select(.leader == $v) | .partition] | join(", ")' <<<"$leaders")"
  xp_probe "$PROBE" $((FOR_S - 5)) all 1 || ex_die "the probe failed."
  xp_publish_start "-$arm" "$TOPIC" "$COUNT" "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":20}"
  sleep 10
  xp_mark "O4 $arm broker $victim"
  xp_step "$arm: broker $victim"
  "xp_broker_$arm" "$victim" || ex_die "$arm of broker $victim failed."
  xp_broker_ready "$victim" 240 "$process" || ex_die "broker $victim didn't come back."
  xp_step "$arm: broker $victim is Ready again"
  xp_probe_end || ex_die "the probe failed."
  run="$(xp_run_wait "$XP_SLUG-$arm" 300)" || ex_die "the run didn't finish."
  xp_drain "$GROUP" "$TOPIC" 120 || ex_die "the consumer didn't catch up."
  xp_step "$arm: everything produced and consumed"
  xp_brokers_until 180 "$XP_BK_WHOLE" || ex_die "broker $victim didn't get back in sync."
  timeline="$(xp_events "$GROUP" processed,marker)"
  xp_value "$arm" "$(jq -cn --argjson v "$victim" --argjson leaders "$leaders" --argjson probed "$probed" --argjson probe "$XP_PROBE" \
    --argjson run "$run" --argjson audit "$(xp_audit "$TOPIC")" --argjson changes "$(xp_leader_changes "$TOPIC")" --argjson events "$timeline" --arg mark "O4 $arm broker $victim" \
    --argjson follows "$(xp_follows_again "$victim" "$PROBE")" "$XP_JQ $XP_JQ_PROBE"'
    ([$events[] | select(.kind == "marker" and .details.label == $mark) | .at] | last | ms) as $t
    | {victim: $v, led: [$leaders[] | select(.leader == $v) | .partition], led_probed: [$probed[] | select(.leader == $v) | .partition],
       outage_acks_1: ($probe | outages("1"; $t)), outage_acks_all: ($probe | outages("all"; $t)),
       new_leader_after_s: ([$changes[] | select(.was == $v and (.at | ms) > $t - 1000) | ((.at | ms) - $t) / 1000 | r1] | first),
       follows_again_after_s: ([$follows[] | ms | select(. > $t) | (. - $t) / 1000 | r1] | first),
       consumer_stall_s: ([$events[] | select(.kind == "processed")] | group_by(.details.partition) | map([.[] | .at | ms] | sort
         | [range(1; length) as $i | (.[$i] - .[$i - 1]) / 1000] | max | r1)),
       producer: ($run.producer | {disconnects, request_timeouts, waited_ms_max: (.queue_ms_max | round)}), failed: ($run.count - $run.delivered), delivered: $run.delivered,
       audit: ($audit | {distinct, duplicates, missing})}')"
  xp_value "consumed_$arm" "$(xp_evidence "$GROUP" "$TOPIC" | jq -c '.evidence | {covered, duplicates, gaps}')"
  xp_release 0 || ex_die "lab-consumer-0 didn't stop."
done

xp_jq '. as $e | def row($a): $e[$a] as $x | ($x.outage_acks_1 | map(select(.partition | IN($x.led_probed[])) | .seconds) | max) as $own
    | ($x.outage_acks_1 | map(select(.partition | IN($x.led_probed[]) | not) | .seconds) | max) as $others
    | "| \($a) | \($x.new_leader_after_s) s | \($x.follows_again_after_s // "–") s | \($own) s | \($others) s | \($x.outage_acks_all | map(.seconds) | join(" / ")) s | \($x.consumer_stall_s | join(" / ")) s | \($x.producer.waited_ms_max / 1000) s, \($x.failed) | \($x.audit.missing) / \($x.audit.duplicates) |";
  "| Fault | New leader after | The broker follows again after | acks=1: its partition fails for | acks=1: the others | acks=all: each partition | Consumer: longest pause per partition | Producer with retries: longest wait of a record, records failed | Missing / duplicates |",
  "|---|---|---|---|---|---|---|---|---|", row("stop"), row("crash"), "",
  "What the writes failed with (crash): acks=1 \([$e.crash.outage_acks_1[].errors[]] | unique | join(", ")); acks=all \([$e.crash.outage_acks_all[].errors[]] | unique | join(", "))."' | xp_observe

xp_check "stop: the leadership is handed over; no write fails for longer than 3 s" \
  '.stop | [.outage_acks_1[], .outage_acks_all[]] | all(.seconds < 3)' '.stop | {acks_1: (.outage_acks_1 | map(.seconds)), acks_all: (.outage_acks_all | map(.seconds))}'
xp_check "crash, acks=1: its partition is gone until the controller misses its heartbeats (broker.session.timeout.ms, 9 s)" \
  '.crash as $c | $c.outage_acks_1 | map(select(.partition | IN($c.led_probed[]))) | all(.seconds > 5 and .seconds < 25)' '.crash as $c | $c.outage_acks_1 | map(select(.partition | IN($c.led_probed[])) | .seconds)'
xp_check "crash, acks=1: the other partitions don't notice" \
  '.crash as $c | $c.outage_acks_1 | map(select(.partition | IN($c.led_probed[]) | not)) | all(.seconds < 3)' '.crash as $c | $c.outage_acks_1 | map(select(.partition | IN($c.led_probed[]) | not) | .seconds)'
xp_check "crash, acks=all: every partition is gone, because the dead broker is in every ISR" \
  '.crash.outage_acks_all | length == 3 and all(.seconds > 2)' '.crash.outage_acks_all | map(.seconds)'
xp_check "crash, acks=all: the partitions it didn't lead are back when it leaves the ISRs or follows again, whichever comes first" \
  '.crash as $c | ([$c.new_leader_after_s, $c.follows_again_after_s] | map(values) | min) as $back | $c.outage_acks_all | map(select(.partition | IN($c.led_probed[]) | not)) | length > 0 and all(.seconds > $back - 2 and .seconds < $back + 2)' \
  '.crash as $c | {new_leader_after_s: $c.new_leader_after_s, follows_again_after_s: $c.follows_again_after_s, seconds: ($c.outage_acks_all | map(select(.partition | IN($c.led_probed[]) | not) | .seconds))}'
xp_check "crash: the consumer stalls, then goes on" '.crash.consumer_stall_s | length == 3 and max > 3' '.crash.consumer_stall_s'
xp_check "crash: the producer with retries sees latency, not errors" '.crash | .failed == 0 and .producer.waited_ms_max > 5000' '.crash | {failed, producer}'
xp_check "nothing is lost or duplicated in either case" '[.stop, .crash] | all(.audit.distinct == '"$COUNT"' and .audit.missing == 0 and .audit.duplicates == 0)' '[.stop, .crash] | map(.audit)'
xp_check "nothing is skipped by the consumer" '[.consumed_stop, .consumed_crash] | all(.gaps == 0 and .covered == '"$COUNT"')' '[.consumed_stop, .consumed_crash]'
xp_brokers_recovered

xp_why "Why did a crash of one broker stop acks=all on partitions it didn't lead, and what ended it: the election, or the broker's return? Why did the partitions it led have to wait longer? Why couldn't the consumer read records that were already in the leader's log? What did the clean stop do in the second before it exited?"
xp_takeaway "a rolling update costs almost nothing, a crash costs up to broker.session.timeout.ms on every partition with a replica there: set the producer's delivery.timeout.ms well above it, let retries do their work, and drain brokers (SIGTERM and enough grace) before you stop them."
xp_finish
