# shellcheck shell=bash
# shellcheck disable=SC2015,SC2016,SC2034  # `a && b || c`; jq programs and scripts for the pods; variables the experiments read
# ---------------------------------------------------------------------------
# experiments/brokers.sh: faults of the shared Kafka brokers, and the way back
# (K.6b: D1, D2, O1, O2, O4; DESIGN §8 "Shared cluster", §11.1).
#
# Every other tenant of the cluster feels these, so a script that sources this
# file runs only with EX11_DISRUPTIVE=1, on a healthy cluster, and leaves it as it
# found it: xp_brokers_restore runs on exit, also after a failure or Ctrl-C. If
# the script itself is killed, a watchdog runs restore-brokers.sh instead. All of
# the way back is kubectl: it doesn't need the console, which needs Kafka.
#
#   xp_brokers_begin                 checks, the baseline, the watchdog (after xp_begin)
#   xp_brokers_restore               undo every fault; wait until the cluster is whole
#   xp_brokers_recovered             restore, and state it as checks of the experiment
#
#   Faults. A broker is a container on one of three nodes, and it can go in more than one way:
#   xp_broker_stop <id>              SIGTERM: it hands its partitions over, exits, and comes back
#   xp_broker_crash <id>             SIGKILL to its JVM: nothing is handed over; the kubelet restarts it
#   xp_broker_cut <id> [peer id...]  it lives, but reaches nobody (or not these brokers)
#   xp_broker_uncut <id>
#   xp_broker_down <id>              stop, and keep down: its node is cordoned, so its pod stays Pending
#   xp_broker_up <id>
#
#   Evidence.
#   xp_brokers                       every broker's own metrics, as JSON (no scrape delay)
#   xp_brokers_sample <csv> / _stop  the same every second or two
#   xp_brokers_until <seconds> <jq>  a predicate over xp_brokers
#   xp_victim <topic> [group]        a leader that is neither the active controller nor the group's coordinator
#   xp_leader_changes <topic>        who took over which partition, when: from the brokers' logs
#   xp_truncations <topic>           where a broker cut its log when it came back
#   xp_follows_again <id> <topic>    when a restarted broker began to follow again
#   xp_probe <topic> <seconds> <acks...> / xp_probe_end   writes without retries: ex11-lab probe
#   xp_kafka <tool> [args]           a Kafka CLI tool as super user (platform scripts/kafka/kafka-cli.sh)
# ---------------------------------------------------------------------------

XP_BK_NS="$EX_KAFKA_NAMESPACE"
XP_BK_IDS=(0 1 2)
XP_BK_CORDON="ex11.lab/cordoned-by" # annotation: the nodes these scripts cordoned, and no others
XP_BK_FLAG=""                       # a file that exists while the cluster may need restoring
XP_BK_SAMPLER=""
: "${XP_BK_TIMEOUT:=420}"

xp_disruptive() { # before anything else
  [[ "${EX11_DISRUPTIVE:-}" == 1 ]] && return 0
  ex_die "${0##*/} stops brokers of the shared Kafka cluster: every topic and every consumer on it is affected, not only the lab's. Make sure nobody needs Kafka now, then run it with EX11_DISRUPTIVE=1."
}

bk() { kubectl -n "$XP_BK_NS" "$@"; }
xp_broker_pod() { printf '%s-kafka-%s' "$EX_KAFKA_CLUSTER" "$1"; }
xp_kafka() { "$(ex_platform_script scripts/kafka/kafka-cli.sh)" "$@"; }

# ---------------------------------------------------------------- what the brokers say

_xp_broker() { # <id>: one broker's metrics as a JSON object; {"up": false} if it doesn't answer
  local out try status
  for try in 1 2 3; do # a dead broker fails at once; only the connection to the remote kind host stalls
    status=0
    out="$(timeout 8 kubectl -n "$XP_BK_NS" exec "$(xp_broker_pod "$1")" -c kafka -- curl -s -m 5 localhost:9404/metrics 2>/dev/null)" || status=$?
    (( status == 124 )) || break
  done
  awk -v id="$1" '
    BEGIN {
      r = "kafka_server_replicamanager_"; c = "kafka_controller_kafkacontroller_"; q = "kafka_server_raft_metrics_current_"
      k[r "leadercount"] = "leaders"; k[r "partitioncount"] = "partitions"
      k[r "underreplicatedpartitions"] = "under_replicated"; k[r "underminisrpartitioncount"] = "under_min_isr"
      k[r "offlinereplicacount"] = "offline_replicas"
      k[c "activecontrollercount"] = "controller"; k[c "offlinepartitionscount"] = "offline_partitions"
      k[c "fencedbrokercount"] = "fenced_brokers"; k[c "preferredreplicaimbalancecount"] = "not_preferred"
      k[q "leader"] = "quorum_leader"; k[q "epoch"] = "quorum_epoch"
    }
    $1 in k { v[k[$1]] = $2 + 0; n++ }
    END {
      printf "{\"id\": %d, \"up\": %s", id, (n > 0 ? "true" : "false")
      for (x in v) printf ", \"%s\": %d", x, v[x]
      print "}"
    }' <<<"$out"
}
xp_brokers() { # [{id, up, leaders, ...}]
  local b pids=() d
  d="$(mktemp -d)"
  for b in "${XP_BK_IDS[@]}"; do _xp_broker "$b" >"$d/$b" & pids+=("$!"); done
  wait "${pids[@]}"
  jq -sc 'sort_by(.id)' "$d"/*
  rm -rf "$d"
}
XP_BK_WHOLE='length == 3 and all(.[]; .up and .under_replicated == 0 and .offline_replicas == 0 and .quorum_leader >= 0 and .fenced_brokers == 0 and .offline_partitions == 0)
  and ([.[] | select(.controller == 1)] | length) == 1'
xp_brokers_until() { # <seconds> <jq predicate>
  local deadline=$((SECONDS + $1)) seen=""
  while (( SECONDS < deadline )); do
    seen="$(xp_brokers)" && jq -e "$2" <<<"$seen" >/dev/null 2>&1 && return 0
    sleep 1
  done
  printf '    brokers: not reached in %ss: %s\n' "$1" "$seen" >&2
  return 1
}
xp_brokers_sample() { # <csv>
  local csv="$1"
  echo "t_s,broker,up,leaders,under_replicated,under_min_isr,controller,quorum_leader" >"$csv"
  (
    trap - EXIT
    while kill -0 "$$" 2>/dev/null; do # $$ is the script, also in here
      t="$(xp_t)"
      xp_brokers | jq -r --arg t "$t" '.[] | [$t, .id, .up, .leaders, .under_replicated, .under_min_isr, .controller, .quorum_leader]
        | map(if . == null then "" else tostring end) | join(",")' >>"$csv" || true
      sleep 1
    done
  ) &
  XP_BK_SAMPLER=$!
}
xp_brokers_sample_stop() {
  if [[ -n "$XP_BK_SAMPLER" ]]; then kill "$XP_BK_SAMPLER" 2>/dev/null || true; fi
  XP_BK_SAMPLER=""
}
xp_brokers_series() { # <csv> <column>: {"<broker>": [[t, value]...]}, only while it answered in full
  jq -Rsc --arg c "$2" 'split("\n") | map(select(. != "") | split(",")) | .[0] as $h | ($h | index($c)) as $i
    | [.[1:][] | select(.[2] == "true") | {b: .[1], t: (.[0] | tonumber), v: (.[$i] | tonumber? // null)} | select(.v != null)]
    | group_by(.b) | map({key: .[0].b, value: map([.t, .v])}) | from_entries' "$1"
}

xp_leaders() { xp_get "/topics/$1" '[.partitions[] | {partition: .id, leader, isr: (.isr | sort), end: .log_end_offset}]' | jq -c .; } # <topic>
xp_victim() { # <topic> [group]
  local controller coordinator=-1 leaders try
  for try in 1 2 3 4 5; do # a coordinator that has just moved doesn't answer yet
    if controller="$(xp_brokers | jq -e '[.[] | select(.controller == 1) | .id] | first')" \
      && { [[ -z "${2:-}" ]] || coordinator="$(xp_group "$2" '.group.coordinator')"; } \
      && leaders="$(xp_leaders "$1")"; then
      jq -er --argjson a "$controller" --argjson b "$coordinator" '[.[].leader | select(. != $a and . != $b)] | first' <<<"$leaders" && return 0
    fi
    (( try == 5 )) || sleep 5
  done
  return 1
}

_xp_broker_logs() { # <grep -E pattern>: "<id> <log line>" of every broker, its last container included
  local b
  for b in "${XP_BK_IDS[@]}"; do
    { bk logs "$(xp_broker_pod "$b")" -c kafka --timestamps --since-time="$XP_SINCE" 2>/dev/null || true
      bk logs "$(xp_broker_pod "$b")" -c kafka --timestamps --since-time="$XP_SINCE" --previous 2>/dev/null || true
    } | { grep -E "$1" || true; } | sed "s/^/$b /"
  done
}
# The state change log of the new leader: exact times (its node's clock), epochs and offsets.
xp_leader_changes() { # <topic>: [{at, partition, leader, epoch, from_offset, isr, was}], oldest first
  _xp_broker_logs "Leader $1-[0-9]+ with topic id" | jq -Rsc --arg topic "$1" 'split("\n") | map(select(. != "")
    | capture("^(?<b>[0-9]) (?<at>[^ ]+) .*Leader [^ ]+-(?<p>[0-9]+) with topic id .* starts at leader epoch (?<e>[0-9]+) from offset (?<o>[0-9]+) .*ISR \\[(?<isr>[0-9,]*)\\].*[Pp]revious leader (Some\\()?(?<was>-?[0-9]+|None)")
    | {at, partition: (.p | tonumber), leader: (.b | tonumber), epoch: (.e | tonumber), from_offset: (.o | tonumber),
       isr: (.isr | split(",") | map(tonumber)), was: (.was | tonumber? // null)}) | sort_by(.at)'
}
xp_truncations() { # <topic>: [{at, broker, partition, offset}]
  _xp_broker_logs "Truncating partition $1-[0-9]+ with" | jq -Rsc 'split("\n") | map(select(. != "")
    | capture("^(?<b>[0-9]) (?<at>[^ ]+) .*Truncating partition [^ ]+-(?<p>[0-9]+) with TruncationState\\(offset=(?<o>[0-9]+)")
    | {at, broker: (.b | tonumber), partition: (.p | tonumber), offset: (.o | tonumber)}) | sort_by(.at)'
}
# A restarted broker follows as soon as it has read the metadata, although the controller refuses to register it
# while its old session lives. It is still in the ISRs, so its fetches count at once.
xp_follows_again() { # <broker id> <topic>: when it began to follow a partition with nothing before: ["<at>"...], oldest first
  _xp_broker_logs "Follower $2-[0-9]+ .*Previous leader None" | jq -Rsc --arg b "$1" 'split("\n") | map(select(startswith($b + " ")) | split(" ")[1]) | sort'
}

# ---------------------------------------------------------------- faults

# The way back comes first on exit: topics and consumers are cleaned up through Kafka.
_xp_fault() {
  local n="${#XP_DEFERRED[@]}"
  (( n > 0 )) && [[ "${XP_DEFERRED[n - 1]}" == xp_brokers_restore ]] || xp_defer xp_brokers_restore
}
xp_broker_process() { # <id>: pod uid and start time of its container; changes with every restart
  bk get pod "$(xp_broker_pod "$1")" -o json 2>/dev/null \
    | jq -r '(first(.status.containerStatuses[]? | select(.name == "kafka")) | .state.running.startedAt // empty) as $s | "\(.metadata.uid) \($s)"' 2>/dev/null || true
}
xp_broker_ready() { # <id> <seconds> [what xp_broker_process said before]: up again, as a new process
  local deadline=$((SECONDS + $2)) now
  while (( SECONDS < deadline )); do
    now="$(xp_broker_process "$1")"
    if [[ -n "$now" && "$now" != "${3:-}" ]] && bk get pod "$(xp_broker_pod "$1")" -o json 2>/dev/null \
      | jq -e 'any(.status.conditions[]?; .type == "Ready" and .status == "True")' >/dev/null; then
      return 0
    fi
    sleep 1
  done
  printf '    broker %s: not Ready after %ss\n' "$1" "$2" >&2
  return 1
}
xp_broker_stop() { # its 30 s of grace are enough to hand over
  _xp_fault
  bk delete pod "$(xp_broker_pod "$1")" --wait=true --timeout=60s >/dev/null
}
# tini is the container's first process and the JVM its child, so a SIGKILL from inside works.
XP_BK_CRASH='for p in /proc/[0-9]*; do
  if [[ "$(cat "$p/comm" 2>/dev/null)" == java ]]; then kill -9 "${p#/proc/}" && exit 0; fi
done
exit 1'
xp_broker_crash() {
  _xp_fault
  local status=0
  bk exec "$(xp_broker_pod "$1")" -c kafka -- bash -c "$XP_BK_CRASH" 2>/dev/null || status=$?
  # 137: the container is gone, and the exec session with it.
  (( status == 0 || status == 137 )) || { printf '    broker %s: no JVM to crash\n' "$1" >&2; return 1; }
}
xp_broker_cut() { # <id> [peer id...]
  local id="$1" ips=() p; shift
  _xp_fault
  for p in "$@"; do ips+=("$(bk get pod "$(xp_broker_pod "$p")" -o jsonpath='{.status.podIP}')") || return 1; done
  CUT_NAMESPACE="$XP_BK_NS" CUT_SECONDS=180 ex11_cut "$(xp_broker_pod "$id")" "${ips[@]}"
}
xp_broker_uncut() { CUT_NAMESPACE="$XP_BK_NS" ex11_uncut "$(xp_broker_pod "$1")"; }
xp_broker_down() { # <id>
  local node
  _xp_fault
  node="$(bk get pod "$(xp_broker_pod "$1")" -o jsonpath='{.spec.nodeName}')" && [[ -n "$node" ]] || return 1
  # The annotation first: a node is never cordoned without saying by whom.
  kubectl annotate node "$node" "$XP_BK_CORDON=$XP_ID-$XP_UTC" --overwrite >/dev/null && kubectl cordon "$node" >/dev/null || return 1
  xp_broker_stop "$1"
}
xp_nodes_uncordon() { # [node...]: only what these scripts cordoned
  local node nodes
  nodes="$(kubectl get nodes -o json | jq -r --arg a "$XP_BK_CORDON" '.items[] | select(.metadata.annotations[$a] != null) | .metadata.name')" || return 1
  for node in $nodes; do
    (( $# == 0 )) || [[ " $* " == *" $node "* ]] || continue
    kubectl uncordon "$node" >/dev/null && kubectl annotate node "$node" "$XP_BK_CORDON-" >/dev/null || return 1
  done
}
xp_broker_up() { # <id>: its data is on one node, which its pod waits for
  local node
  node="$(kubectl get pv -o json | jq -r --arg c "data-$(xp_broker_pod "$1")" --arg ns "$XP_BK_NS" 'first(.items[]
    | select(.spec.claimRef.namespace == $ns and .spec.claimRef.name == $c) | .spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0])')"
  [[ -n "$node" ]] && xp_nodes_uncordon "$node"
}

# ---------------------------------------------------------------- the write probe

XP_PROBE="" XP_PROBE_PID=""
xp_probe() { # <topic> <seconds> <acks...>: returns once it writes
  local topic="$1" seconds="$2" args=() a deadline=$((SECONDS + 90)); shift 2
  for a in "$@"; do args+=(--acks "$a"); done
  xp_lab lab probe --topic "$topic" --seconds "$seconds" "${args[@]}" >"$XP_JAR/probe.json" &
  XP_PROBE_PID=$!
  until grep -q "PROBING $topic " <<<"$(kubectl -n "$EX_NAMESPACE" logs -l app.kubernetes.io/name=ex11-lab --tail=20 2>/dev/null)"; do
    (( SECONDS < deadline )) && kill -0 "$XP_PROBE_PID" 2>/dev/null || { printf '    the probe did not start\n' >&2; return 1; }
    sleep 1
  done
}
xp_probe_end() { wait "$XP_PROBE_PID" && XP_PROBE="$(cat "$XP_JAR/probe.json")"; } # its report in $XP_PROBE
# jq over that report (needs $XP_JQ): per partition, the outage that a fault at $t (ms, the cluster's clock) began, 0 if it didn't;
# one that hadn't ended counts to the end. The shared host has hiccups of its own, which aren't the experiment's.
XP_JQ_PROBE='def outages($acks; $t): . as $p | (($t - (.started_at | ms)) / 1000) as $at | [.partitions[] | select(.acks == $acks)
    | [.outages[] | select(.from_s > $at - 1 and .from_s < $at + 12)] as $o
    | {partition, seconds: ([$o[] | .seconds // ($p.seconds - .from_s)] | max // 0 | r1), errors: ([$o[].errors | keys[]] | unique)}];'

# ---------------------------------------------------------------- before and after

xp_kafka_cr_ready() {
  bk get kafka "$EX_KAFKA_CLUSTER" -o json \
    | jq -e '.status.observedGeneration == .metadata.generation and any(.status.conditions[]?; .type == "Ready" and .status == "True")' >/dev/null
}
# The other tenants' consumer groups that have members: [{group, members}]. The lab's own come and go.
xp_tenant_groups() {
  local out
  out="$(xp_kafka kafka-consumer-groups --describe --all-groups --state 2>/dev/null)" || return 1
  awk '$1 != "GROUP" && $1 !~ /^ex11\./ && $NF ~ /^[0-9]+$/ && $NF > 0 { print $1, $NF }' <<<"$out" \
    | jq -Rsc 'split("\n") | map(select(. != "") | split(" ") | {group: .[0], members: (.[1] | tonumber)})'
}
xp_leader_election() { xp_kafka kafka-leader-election --election-type preferred --all-topic-partitions; }

xp_brokers_begin() {
  local groups cordoned
  ex_require timeout
  cordoned="$(kubectl get nodes -o json | jq -r '[.items[] | select(.spec.unschedulable) | .metadata.name] | join(" ")')"
  [[ -z "$cordoned" ]] || ex_die "$cordoned is cordoned already: experiments/restore-brokers.sh undoes what an interrupted experiment left."
  xp_kafka_cr_ready || ex_die "the Kafka CR isn't Ready: kubectl -n $XP_BK_NS get kafka."
  [[ -z "$(bk get kafka "$EX_KAFKA_CLUSTER" -o jsonpath='{.spec.cruiseControl}')" ]] \
    || ex_die "Cruise Control is on: switch it off first (archistrate-platform: scripts/kafka/cruise-control.sh off)."
  xp_brokers_until 30 "$XP_BK_WHOLE" || ex_die "the brokers aren't healthy, so breaking one would prove nothing."
  groups="$(xp_tenant_groups)" || ex_die "listing the consumer groups failed."
  xp_value tenants_before "$groups"
  if [[ "$groups" == "[]" ]]; then
    ex_ok "no other consumer group is active on the cluster"
  else
    ex_warn "other consumer groups will feel this: $(jq -r 'map(.group) | join(", ")' <<<"$groups")"
  fi
  XP_BK_FLAG="$XP_RESULTS/.brokers-$$"
  echo "$XP_ID $XP_UTC" >"$XP_BK_FLAG"
  _xp_fault
  # A SIGKILL skips the exit trap.
  setsid bash "$XP_DIR/restore-brokers.sh" --watch "$$" "$XP_BK_FLAG" >"$XP_RESULTS/.watchdog.log" 2>&1 </dev/null &
  disown
  ex_ok "the brokers are whole; a watchdog restores them if this script dies"
}

xp_brokers_restore() { # safe to repeat, and when nothing happened
  local b deadline
  xp_brokers_sample_stop
  xp_nodes_uncordon || return 1
  for b in "${XP_BK_IDS[@]}"; do xp_broker_uncut "$b" >/dev/null 2>&1 || true; done
  xp_brokers_until "$XP_BK_TIMEOUT" "$XP_BK_WHOLE" || return 1
  # Kafka does this itself too, but only every 5 minutes (auto.leader.rebalance.enable).
  if ! xp_brokers | jq -e 'all(.[]; .not_preferred == 0)' >/dev/null; then xp_leader_election >/dev/null || return 1; fi
  deadline=$((SECONDS + XP_BK_TIMEOUT)) # the operator looks every 2 minutes
  until xp_kafka_cr_ready; do
    (( SECONDS < deadline )) || { printf '    the Kafka CR is still not Ready\n' >&2; return 1; }
    sleep 5
  done
  if [[ -n "$XP_BK_FLAG" ]]; then rm -f "$XP_BK_FLAG"; fi
}

xp_brokers_recovered() {
  local deadline
  xp_step "Restore: every broker back, every replica in sync, preferred leaders"
  xp_brokers_restore || ex_die "the brokers aren't whole again: experiments/restore-brokers.sh."
  xp_brokers_until 30 "$XP_BK_WHOLE and all(.[]; .not_preferred == 0)" || true
  xp_value brokers_after "$(xp_brokers)"
  deadline=$((SECONDS + 180)) # consumers with a long back-off
  while :; do
    xp_value tenants_after "$(xp_tenant_groups || echo '[]')"
    xp_tenants_back && break
    (( SECONDS < deadline )) || break
    sleep 10
  done
  xp_step "The cluster is as before"
  xp_check "afterwards: three brokers, every replica in sync, preferred leaders" ".brokers_after | $XP_BK_WHOLE and all(.[]; .not_preferred == 0)" \
    '.brokers_after | map({id, leaders, under_replicated})'
  xp_check "afterwards: every other consumer group has members again" "$XP_BK_TENANTS_BACK" '{before: .tenants_before, after: .tenants_after}'
}
XP_BK_TENANTS_BACK='. as $e | all($e.tenants_before[]; .group as $g | any($e.tenants_after[]; .group == $g))'
xp_tenants_back() { jq -e "$XP_BK_TENANTS_BACK" "$XP_EVIDENCE" >/dev/null; }
