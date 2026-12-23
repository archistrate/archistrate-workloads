#!/usr/bin/env bash
# D1: three producers, one dead leader: acks=0, acks=1, acks=all.
#
# One fault for all three, so they are comparable: the broker that leads a partition
# of each topic loses its followers (its packets to the other brokers are dropped),
# goes on taking writes for a while, and then crashes. The producers never lose their
# connection to it before that.
#
# A plain crash (--cut-s 0) loses acks=1 records only if it falls into the few
# milliseconds before the followers fetch them: try it, and count.
#
# STOPS A BROKER OF THE SHARED CLUSTER: needs EX11_DISRUPTIVE=1.
#
# Usage: EX11_DISRUPTIVE=1 experiments/D1.sh [--pace 300] [--for-s 60] [--cut-s 15] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"
PACE=300 FOR_S=60 CUT_S=15
xp_options "PACE FOR_S CUT_S" "$@"
xp_disruptive

xp_begin D1 "acks against a dead leader"
xp_book "ch. 3 (acks, retries, idempotence), ch. 7 (reliable delivery, unclean and clean elections)"
xp_predict "acks=1 means: the leader has it. This leader has lost its followers, so from that moment on it confirms records that exist once. After broker.session.timeout.ms the others elect a new leader without them, and when the old one comes back, it cuts its log to the new leader's: the producer was told all N were written, and some are gone. acks=0 loses the same ones, and nobody was told anything. With acks=all the leader can't confirm without its followers; the producer waits, retries at the new leader, and loses and duplicates nothing."
xp_param "Fault" "the leader of one partition of each topic (not the active controller) can't reach the other brokers for $CUT_S s, then SIGKILL"
xp_param "Producers" "3 at once, the same $((PACE * FOR_S)) events at $PACE/s each, own topic with 3 partitions, RF 3, min.insync.replicas 2"

xp_brokers_begin
COUNT=$((PACE * FOR_S))
declare -A SPEC=([acks-0]='"delivery":"at-most-once"' [acks-1]='"delivery":"at-least-once","acks":"1"' [acks-all]='"delivery":"idempotent"')
ARMS=(acks-0 acks-1 acks-all)
declare -A TOPIC
for arm in "${ARMS[@]}"; do xp_topic "-$arm" 3 2; TOPIC[$arm]="$XP_TOPIC"; done
victim="$(xp_victim "${TOPIC[acks-1]}")" || ex_die "every leader is the controller too: run it again."
peers=(); for b in "${XP_BK_IDS[@]}"; do [[ "$b" == "$victim" ]] || peers+=("$b"); done
for arm in "${ARMS[@]}"; do
  xp_value "leaders_$arm" "$(xp_leaders "${TOPIC[$arm]}")"
  [[ "$(xp_jq ".[\"leaders_$arm\"] | any(.leader == $victim)")" == true ]] || ex_die "broker $victim leads no partition of ${TOPIC[$arm]}: run it again."
done
xp_value victim "$victim"

xp_clock
xp_step "Three producers start"
for arm in "${ARMS[@]}"; do
  xp_publish_start "-$arm" "${TOPIC[$arm]}" "$COUNT" "{\"seed\":42,\"pace\":$PACE,\"linger_ms\":20,${SPEC[$arm]}}"
done
sleep 12
process="$(xp_broker_process "$victim")"
# One marker, before the fault: a marker is a Kafka record too, and its topic may be led by the broker that is cut off.
if (( CUT_S > 0 )); then
  xp_mark "D1 broker $victim loses its followers for $CUT_S s, then crashes"
  xp_broker_cut "$victim" "${peers[@]}" || ex_die "cutting broker $victim off failed."
  xp_step "Broker $victim no longer reaches brokers ${peers[*]}; the producers still reach it"
  sleep "$CUT_S"
else
  xp_mark "D1 broker $victim crashes"
fi
xp_broker_crash "$victim" || ex_die "crashing broker $victim failed."
xp_step "SIGKILL to broker $victim"
xp_broker_uncut "$victim" || true # the routes live in the pod, which survives the crash of its container
xp_broker_ready "$victim" 240 "$process" || ex_die "broker $victim didn't come back."
xp_step "Broker $victim is Ready again"
for arm in "${ARMS[@]}"; do
  state="$(xp_run_wait "$XP_SLUG-$arm" 300)" || state="$(xp_get /lab ".runs[] | select(.id == \"$XP_SLUG-$arm\") | .state")"
  xp_value "run_$arm" "$(jq -c '{phase, delivered, message, producer: (.producer | {disconnects, request_timeouts, waited_ms_max: (.queue_ms_max | round)})}' <<<"$state")"
done
xp_brokers_until 240 "$XP_BK_WHOLE" || ex_die "broker $victim didn't get back in sync."
xp_step "Every replica is in sync again: read the topics"
for arm in "${ARMS[@]}"; do
  xp_value "$arm" "$(jq -cn --argjson n "$COUNT" --argjson v "$victim" --argjson e "$(cat "$XP_EVIDENCE")" --arg a "$arm" \
    --argjson audit "$(xp_audit "${TOPIC[$arm]}")" --argjson changes "$(xp_leader_changes "${TOPIC[$arm]}")" --argjson cuts "$(xp_truncations "${TOPIC[$arm]}")" '
    ($e["leaders_" + $a] | map(select(.leader == $v) | .partition)) as $led
    | {confirmed: (if $a == "acks-0" then null else $e["run_" + $a].delivered end), in_topic: $audit.distinct, lost: ($n - $audit.distinct), duplicates: $audit.duplicates,
       partitions: $led, new_leader: ([$changes[] | select(.was == $v and (.partition | IN($led[]))) | {partition, leader, epoch, from_offset}] | first),
       cut_to: ([$cuts[] | select(.broker == $v and (.partition | IN($led[]))) | .offset] | first)}')"
done

xp_jq '. as $e | "| Producer | Told “written” | In the topic | Lost | Twice | Longest wait of a record in the producer |", "|---|---|---|---|---|---|",
  (("acks-0", "acks-1", "acks-all") as $a | $e[$a] as $x | "| \($a) | \($x.confirmed // "never told") | \($x.in_topic) | \($x.lost) | \($x.duplicates) | \($e["run_" + $a].producer.waited_ms_max / 1000) s |"),
  "", "acks=1: the new leader (broker \($e["acks-1"].new_leader.leader // "?")) started epoch \($e["acks-1"].new_leader.epoch // "?") at offset \($e["acks-1"].new_leader.from_offset // "?"); when broker \($e.victim) came back it cut its log to offset \($e["acks-1"].cut_to // "?")."' | xp_observe

if (( CUT_S > 0 )); then
  xp_check "acks=1: records the producer was told are written are gone" '.["acks-1"] | .lost > 0 and .confirmed == '"$COUNT" '.["acks-1"] | {confirmed, in_topic, lost}'
  xp_check "acks=0: records are gone" '.["acks-0"].lost > 0' '.["acks-0"].lost'
  xp_check "the old leader cut its log to where the new one had started" '.["acks-1"] | .cut_to != null and .cut_to == .new_leader.from_offset' '.["acks-1"] | {cut_to, new_leader}'
else
  ex_ok "a plain crash: acks=0 lost $(xp_jq '.["acks-0"].lost'), acks=1 lost $(xp_jq '.["acks-1"].lost')"
fi
xp_check "acks=all, idempotent: nothing lost, nothing twice" '.["acks-all"] | .lost == 0 and .duplicates == 0 and .confirmed == '"$COUNT" '.["acks-all"] | {confirmed, lost, duplicates}'
xp_check "acks=all: it waited instead, until a new leader had the records" '.["run_acks-all"].producer.waited_ms_max > 5000' '.["run_acks-all"].producer'
xp_brokers_recovered

xp_why "At which moment was a lost acks=1 record lost: when the leader confirmed it, when it crashed, or when it came back? Why couldn't the other brokers have elected a leader that had it? What would min.insync.replicas=2 have changed for the acks=1 producer?"
xp_takeaway "acks=1 is a promise of one machine. For data that matters: acks=all, idempotence, RF 3 and min.insync.replicas=2 together; any three of them leave a gap."
xp_finish
