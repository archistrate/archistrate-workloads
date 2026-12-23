#!/usr/bin/env bash
# D2: min.insync.replicas=2 with one broker down, then with two.
#
# A probe writes to every partition five times a second without retries, with acks=all and with
# acks=1, while first one broker is stopped and kept down, then a second one. All three
# nodes are controllers too, so the second one also takes the majority of the KRaft
# quorum with it.
#
# --second cut: the second broker isn't stopped but loses its network. It can't say
# goodbye, and nobody is left to remove it from the ISRs: compare the errors.
#
# STOPS TWO OF THREE BROKERS OF THE SHARED CLUSTER: needs EX11_DISRUPTIVE=1. For about
# half a minute nobody can write with acks=all, and no metadata can change.
#
# Usage: EX11_DISRUPTIVE=1 experiments/D2.sh [--second stop|cut] [--down-s 30] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"
SECOND=stop DOWN_S=30
xp_options "SECOND DOWN_S" "$@"
[[ "$SECOND" == stop || "$SECOND" == cut ]] || ex_die "--second is stop or cut."
xp_disruptive

xp_begin D2 "min.insync.replicas with one and with two brokers down"
xp_book "ch. 7 (minimum in-sync replicas), ch. 6 (KRaft)"
if [[ "$SECOND" == stop ]]; then
  xp_predict "One broker down: the ISR shrinks to two, which is enough; acks=all goes on after a hiccup. Two down: the second one hands its leaderships to the survivor and leaves the ISRs, which now have one member. acks=all is refused at once with NOT_ENOUGH_REPLICAS: the topic is read-only for those who asked for safety. acks=1 is still accepted, by the only broker that has the data. The KRaft quorum has lost its majority: no leader election, no topic, no ISR can change until a second node is back. Then everything recovers by itself, and nothing that was acknowledged is gone."
else
  xp_predict "One broker down: the ISR shrinks to two, acks=all goes on. The second one disappears without a word, and with it the majority of the KRaft quorum: nobody can remove it from the ISRs or elect new leaders. So the survivor still counts two in-sync replicas, takes the records, and waits for an acknowledgement that never comes: a timeout, not NOT_ENOUGH_REPLICAS. The partitions the second broker led have no reachable leader at all, for acks=1 either."
fi
xp_param "Fault" "a broker stopped and kept down; $DOWN_S s later a second one: $SECOND; $DOWN_S s later both may return"
xp_param "Topic" "3 partitions, RF 3, min.insync.replicas 2"
xp_param "Probe" "every partition, every 200 ms, no retries, 2 s timeout, with acks=all and with acks=1"

xp_brokers_begin
xp_topic "" 3; TOPIC="$XP_TOPIC"
view="$(xp_brokers)"
# The survivor is the active controller, so what happens to the quorum isn't an election.
survivor="$(jq '.[] | select(.controller == 1) | .id' <<<"$view")"
others=(); for b in "${XP_BK_IDS[@]}"; do [[ "$b" == "$survivor" ]] || others+=("$b"); done
xp_value brokers "{\"first\":${others[0]},\"second\":${others[1]},\"survivor\":$survivor}"
xp_value leaders "$(xp_leaders "$TOPIC")"
# The probe's clock is the kind node's, which may be off by seconds.
skew=$(( $(bk exec "$(xp_broker_pod "$survivor")" -c kafka -- date +%s%3N) - $(xp_ms) ))
node_ms() { echo $(( $(xp_ms) + skew )); }

xp_probe "$TOPIC" $(( 2 * DOWN_S + 110 )) all 1 || ex_die "the probe failed."
xp_clock
xp_step "The probe writes; the survivor will be broker $survivor, the active controller"
sleep 8
one="$(node_ms)"
xp_step "Stop broker ${others[0]} and keep it down"
xp_broker_down "${others[0]}" || ex_die "stopping broker ${others[0]} failed."
sleep "$DOWN_S"
xp_value one_down "$(xp_brokers)"
two="$(node_ms)"
xp_step "Broker ${others[1]}: $SECOND"
if [[ "$SECOND" == stop ]]; then xp_broker_down "${others[1]}"; else xp_broker_cut "${others[1]}"; fi || ex_die "$SECOND of broker ${others[1]} failed."
settled="$(node_ms)"
sleep "$DOWN_S"
xp_value two_down "$(xp_brokers)"
back="$(node_ms)"
xp_step "Both may come back"
xp_nodes_uncordon || ex_die "uncordoning failed."
xp_broker_uncut "${others[1]}" >/dev/null 2>&1 || true
xp_brokers_until 300 "$XP_BK_WHOLE" || ex_die "the brokers didn't get back in sync."
xp_step "Three brokers, every replica in sync"
xp_probe_end || ex_die "the probe failed."
xp_step "The probe ended"

xp_value probe "$XP_PROBE"
# Per phase, acks and partition: the seconds in which writes failed, and with what.
xp_value phases "$(jq -c --argjson one "$one" --argjson two "$two" --argjson settled "$settled" --argjson back "$back" "$XP_JQ"'
  . as $p | ($p.started_at | ms) as $t0 | $p.seconds as $total
  | [["one", $one, $two], ["two", $settled, $back]] | map(. as [$name, $from, $to] | (($from - $t0) / 1000) as $a | (($to - $t0) / 1000) as $b
    | {key: $name, value: ($p.partitions | map({acks, partition, failing_s: ([.outages[]
          | ([(.to_s // $total), $b] | min) - ([.from_s, $a] | max) | select(. > 0)] | add // 0 | r1),
        share: (([.outages[] | ([(.to_s // $total), $b] | min) - ([.from_s, $a] | max) | select(. > 0)] | add // 0) / ($b - $a) | r1 | [., 1] | min),
        errors: ([.outages[] | select((.to_s // $total) > $a and .from_s < $b) | .errors | keys[]] | unique)}))})
  | from_entries' <<<"$XP_PROBE")"
xp_value kept "$(xp_leaders "$TOPIC" | jq -c --argjson p "$XP_PROBE" '{acknowledged: ([$p.partitions[].ok] | add), in_topic: (map(.end) | add)}')"

xp_jq '. as $e | "| | acks | Partition | Writes failed for | With |", "|---|---|---|---|---|",
  (("one", "two") as $ph | $e.phases[$ph][] | "| \(if $ph == "one" then "one broker down" else "two brokers down" end) | \(.acks) | \(.partition) | \(.failing_s) s (\(.share * 100)%) | \(.errors | join(", ")) |"),
  "", "The quorum, seen by broker \($e.brokers.survivor): with one broker down the leader is \($e.one_down[] | select(.id == $e.brokers.survivor) | .quorum_leader); with two down \($e.two_down[] | select(.id == $e.brokers.survivor) | if .quorum_leader < 0 then "there is none" else "it is \(.quorum_leader)" end)."' | xp_observe

xp_check "one broker down: acks=all goes on" '.phases.one | map(select(.acks == "all")) | length == 3 and all(.failing_s < 4)' '.phases.one | map(select(.acks == "all") | .failing_s)'
if [[ "$SECOND" == stop ]]; then
  xp_check "two down: acks=all is refused on every partition with NOT_ENOUGH_REPLICAS" \
    '.phases.two | map(select(.acks == "all")) | length == 3 and all(.share >= 0.9 and (.errors | index("NotEnoughReplicas")))' '.phases.two | map(select(.acks == "all") | {partition, share, errors})'
  xp_check "two down: acks=1 is still accepted, by the one broker that is left" '.phases.two | map(select(.acks == "1")) | length == 3 and all(.share <= 0.2)' \
    '.phases.two | map(select(.acks == "1") | {partition, share, errors})'
else
  xp_check "two down: acks=all fails on every partition, but by timeouts: nobody could shrink the ISR" \
    '.phases.two | map(select(.acks == "all")) | length == 3 and all(.share >= 0.9 and (.errors | index("NotEnoughReplicas") | not))' '.phases.two | map(select(.acks == "all") | {partition, share, errors})'
  xp_check "two down: acks=1 fails only where the second broker led" '.phases.two | map(select(.acks == "1")) | any(.share >= 0.9) and any(.share <= 0.2)' \
    '.phases.two | map(select(.acks == "1") | {partition, share, errors})'
fi
xp_check "two down: the KRaft quorum has no leader and no active controller" \
  '. as $e | .two_down | ([.[] | select(.id == $e.brokers.survivor) | .quorum_leader] == [-1]) and all(.[]; (.controller // 0) == 0)' '.two_down | map({id, up, controller, quorum_leader})'
xp_check "everything that was acknowledged is still there" '.kept.in_topic >= .kept.acknowledged' '.kept'
xp_brokers_recovered

xp_why "In the two-broker phase, which of the two settings protected the data: acks or min.insync.replicas? What would have happened to the acks=1 records if the survivor had died too? Why may the topic hold more records than were acknowledged? A cluster with separate controllers would have kept its quorum: what would that have changed?"
xp_takeaway "RF 3 with min.insync.replicas=2 survives one broker, for reads and writes. Losing two costs availability, not data. With combined nodes it also costs the control plane, which is why production clusters keep controllers on nodes of their own."
xp_finish
