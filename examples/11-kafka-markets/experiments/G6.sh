#!/usr/bin/env bash
# G6: stop one of two consumers (DESIGN §11.1, the worked example; built in K.4b).
#
#   1. publish N events (★ 100,000, seed 42, pace max) into a fresh
#      ex11.scratch.g6-<UTC> with 6 partitions ("Publish N events", a bounded run);
#   2. start lab-consumer-0 and -1 in group ex11.lab-consumer.g6-<variant>-<protocol>-<UTC>:
#      cooperative-sticky (or KIP-848's consumer protocol), auto-commit every 5 s,
#      2 ms per record (~500 events/s each, so the backlog lasts ~100 s);
#   3. at t = 30 s, the variant on -1: stop | crash | pause | static (a crash with
#      static membership);
#   4. observe: the reassignment on the timeline, the lag per partition every 2 s;
#   5. at t = 60 s, start -1 again;
#   6. once the lag is 0: the results file experiments/results/G6/<UTC>.md (with
#      the lag samples in <UTC>.csv and a summary in <UTC>.json).
#
# Every step is a Lab action through the console's API (audited, marked on the
# timeline), so the same run can be done by hand in the Lab area. Afterwards the
# instances' overrides are reset and the topic deleted (--keep keeps both); the
# group stays until teardown.sh (or Kafka expires its offsets after 7 days).
#
# Usage: experiments/G6.sh [--variant stop|crash|pause|static] [--protocol classic|consumer]
#          [--count N] [--seed S] [--delay-ms MS] [--stop-at S] [--restart-at S] [--timeout S] [--keep]
# Exit status 0: zero gaps and duplicates consistent with the variant.
# shellcheck disable=SC2016  # jq programs: their $variables are jq's
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

VARIANT=stop PROTOCOL=classic COUNT=100000 SEED=42 DELAY_MS=2 STOP_AT=30 RESTART_AT=60 TIMEOUT=600 KEEP=0
AUTO_COMMIT_MS=5000
while (( $# )); do
  case "$1" in
    --variant) VARIANT="$2"; shift 2 ;;
    --protocol) PROTOCOL="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --delay-ms) DELAY_MS="$2"; shift 2 ;;
    --stop-at) STOP_AT="$2"; shift 2 ;;
    --restart-at) RESTART_AT="$2"; shift 2 ;;
    --timeout) TIMEOUT="$2"; shift 2 ;;
    --keep) KEEP=1; shift ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) ex_die "unknown option $1 (--help)" ;;
  esac
done
case "$VARIANT" in stop|crash|pause|static) ;; *) ex_die "--variant is stop, crash, pause or static" ;; esac
case "$PROTOCOL" in classic|consumer) ;; *) ex_die "--protocol is classic or consumer" ;; esac
(( RESTART_AT > STOP_AT )) || ex_die "--restart-at must come after --stop-at"

xp_init G6
TOPIC="ex11.scratch.g6-$XP_UTC"
GROUP="ex11.lab-consumer.g6-$VARIANT-$PROTOCOL-$XP_UTC"
RUN="g6-$XP_UTC"
BASE="$XP_OUT/$XP_UTC"
CSV="$BASE.csv"
STEPS=()   # "<epoch ms>|<text>"

step() { STEPS+=("$(xp_ms)|$*"); ex_log "$*"; }
# Seconds since the consumers' start (the script's clock).
t_of_ms() { awk -v ms="$1" -v t0="$XP_T0_MS" 'BEGIN { printf "%.1f", (ms - t0) / 1000 }'; }
wait_until() { # <t seconds>
  local left
  left="$(awk -v now="$(xp_ms)" -v t0="$XP_T0_MS" -v at="$1" 'BEGIN { d = at - (now - t0) / 1000; print (d > 0 ? d : 0) }')"
  sleep "$left"
}

created_topic=0
g6_cleanup() {
  xp_lag_stop
  if (( ! KEEP )); then
    xp_consumer_reset 0 >/dev/null 2>&1 || true
    xp_consumer_reset 1 >/dev/null 2>&1 || true
    (( created_topic )) && { xp_topic_delete "$TOPIC" >/dev/null 2>&1 || true; }
    # Leave the Lab idle: the next run (a sweep) checks that -0 and -1 are stopped.
    for _ in {1..15}; do
      [[ "$(xp_get /lab '[.components[] | select(.name == "lab-consumer") | .instances[]
        | select(.ordinal < 2 and .in_sync and (.phase == "stopped" or .phase == "crashed"))] | length' 2>/dev/null)" == 2 ]] \
        && break
      sleep 2
    done
  fi
  xp_cleanup
}
trap g6_cleanup EXIT

# 0. The two instances are idle (not in any group).
for n in 0 1; do
  phase="$(xp_consumer_status "$n" '.phase')" || ex_die "lab-consumer-$n reports no status: is StatefulSet lab-consumer up?"
  [[ "$phase" == stopped || "$phase" == crashed ]] \
    || ex_die "lab-consumer-$n is $phase: stop it first (Lab area, or reset its overrides)."
done
for n in 0 1; do xp_consumer_reset "$n" >/dev/null || ex_die "resetting lab-consumer-$n's overrides failed."; done

# 1. The backlog. The timeline is read from a minute before (the cluster's clock may lag).
XP_T0_MS="$(xp_ms)"
SINCE="$(date -u -d "@$(( XP_T0_MS / 1000 - 60 ))" +%Y-%m-%dT%H:%M:%S.000000Z)"
step "Publish $COUNT events into $TOPIC (6 partitions; seed $SEED, pace max; run $RUN)"
xp_topic_create "$TOPIC" 6 1 || ex_die "creating $TOPIC failed (the scratch budget?)."
created_topic=1
xp_run "$RUN" "$(jq -cn --argjson c "$COUNT" --arg t "$TOPIC" --argjson s "$SEED" '{count: $c, target: $t, seed: $s, pace: "max"}')" \
  || ex_die "starting the run failed."
run="$(xp_run_wait "$RUN" 600)" || ex_die "run $RUN didn't finish."
step "Published: $(jq -r '.delivered' <<<"$run") events acknowledged ($(jq -r '.started_at[11:19] + " → " + .finished_at[11:19]' <<<"$run") UTC)"
high="$(xp_get "/topics/$TOPIC" '[.partitions[].log_end_offset] | add')"

# 2. Two consumers. t = 0 from here.
spec="$(jq -cn --arg t "$TOPIC" --arg g "$GROUP" --argjson d "$DELAY_MS" --argjson a "$AUTO_COMMIT_MS" \
  --arg p "$PROTOCOL" --argjson st "$([[ "$VARIANT" == static ]] && echo true || echo false)" \
  '{state: "running", topic: $t, group: $g, processing_delay_ms: $d, commit: "auto", auto_commit_ms: $a,
    group_protocol: $p, assignor: "cooperative-sticky", static_membership: $st}')"
XP_T0_MS="$(xp_ms)"
xp_lag_start "$GROUP" "$CSV"
step "Start lab-consumer-0 and -1 in $GROUP"
xp_consumer 0 "$spec" || ex_die "starting lab-consumer-0 failed."
xp_consumer 1 "$spec" || ex_die "starting lab-consumer-1 failed."
deadline=$((SECONDS + 90))
until [[ "$(xp_group "$GROUP" '[.group.members[] | select((.assignment | length) > 0)] | length' 2>/dev/null || echo 0)" == 2 ]]; do
  (( SECONDS < deadline )) || ex_die "lab-consumer-0 and -1 didn't both get partitions within 90 s."
  sleep 1
done
owners="$(xp_group "$GROUP" '[.group.members[] | "\(.client_id) [\([.assignment[].partition] | sort | join(","))]"] | sort | join(", ")')"
step "Both members have partitions: $owners"

# 3. The variant on -1.
wait_until "$STOP_AT"
case "$VARIANT" in
  stop) step "Stop lab-consumer-1 (commit, close(): it leaves the group)"; xp_consumer 1 '{"state":"stopped"}' ;;
  pause) step "Pause lab-consumer-1 (it keeps its partitions)"; xp_consumer 1 '{"state":"paused"}' ;;
  crash) step "Crash lab-consumer-1 (exit 137: no LeaveGroup, no commit)"; xp_consumer 1 '{"state":"crashed"}' ;;
  static) step "Crash lab-consumer-1, a static member (exit 137: no LeaveGroup, no commit)"; xp_consumer 1 '{"state":"crashed"}' ;;
esac || ex_die "the $VARIANT action failed."

# 4-5. Restart.
wait_until "$RESTART_AT"
step "Start lab-consumer-1 again"
xp_consumer 1 '{"state":"running"}' || ex_die "restarting lab-consumer-1 failed."

# 6. Until every partition committed its log end.
deadline=$((SECONDS + TIMEOUT))
while :; do
  lag="$(xp_group "$GROUP" '[.partitions[] | select(.committed != null) | .lag] as $l | if ($l | length) == 6 then ($l | add) else -1 end' 2>/dev/null || echo -1)"
  [[ "$lag" == 0 ]] && break
  (( SECONDS < deadline )) || ex_die "the lag didn't reach 0 within ${TIMEOUT}s (last: $lag)."
  sleep 2
done
step "Drained: every partition committed its log end"
sleep 4 # the last processed ranges (flushed each second) and commit callbacks
xp_lag_stop

# ---- Evidence
ev="$(xp_evidence "$GROUP" "$TOPIC")" || ex_die "the evidence of $GROUP is unavailable."
tl="$(xp_get "/lab/timeline?group=$GROUP&since=$SINCE&limit=5000&kind=joined,assigned,revoked,lost,stopped,crashed,paused,resumed,committed,leaving,poll-error,lab-action,marker")"
printf '%s' "$tl" >"$XP_JAR/timeline.json"
spec_applied="$(xp_consumer_status 0 '.effective')"
# Cluster times → seconds since the consumers' start on the cluster's clock (the
# start of lab-consumer-0 as the console stamped it): kind's VM clock drifts from
# the workstation's (K.4a), so the timeline's times aren't compared with the script's.
t0c="$(jq -r --arg g "$GROUP" '[.events[] | select(.kind == "lab-action" and .details.target == "lab/lab-consumer/0"
  and .details.spec.group == $g)] | first | .at // empty' <<<"$tl")"
[[ -n "$t0c" ]] || t0c="$(jq -r '.events[0].at' <<<"$tl")"
JQ_T='def ms: (.[0:19] + "Z" | fromdateiso8601) * 1000 + (.[20:23] | tonumber);
      def t($t0): ((ms - ($t0 | ms)) / 1000 * 10 | round / 10);'

rate=0; (( DELAY_MS > 0 )) && rate=$((1000 / DELAY_MS))
summary="$(jq -c --arg v "$VARIANT" --arg proto "$PROTOCOL" --argjson count "$COUNT" --argjson rate "$rate" --argjson ac "$AUTO_COMMIT_MS" \
  --slurpfile tls "$XP_JAR/timeline.json" "$JQ_T"'
  .evidence as $e
  | $tls[0] as $tl
  | ([$tl.events[] | select(.instance == "lab-consumer-1" and .kind == "crashed")] | first) as $crash
  # About 0 after a stop or a pause; after a crash, at most one auto-commit interval (+1 s of batch) of work.
  | (if $v == "stop" or $v == "pause" then ([10, ($count / 1000 | floor)] | max)
     else (($ac / 1000 + 1) * $rate) end) as $bound
  # Partitions the action released (not the initial hand-over or the restart, which are revokes). A crashed
  # A crashed member can get its partitions back once its session expires: released, but not moved.
  | [$e.partitions[] | .partition as $p | .moves[] | select(.released_by != "revoked") | . + {partition: $p}] as $released
  | [$released[] | select(.from != .to)] as $acted
  | {variant: $v, protocol: $proto, group: $e.group, topic: $e.topic, published: $count, processed: $e.records, covered: $e.covered,
     duplicates: $e.duplicates, gaps: $e.gaps, moved: $e.moved,
     moved_by_action: ([$acted[].partition] | unique), complete: .complete,
     crashed_at: ($crash.at // null),
     reassignment_s: ([$released[].seconds] | if length > 0 then max else null end),
     # The duplicates are the work done after the last commit, in seconds at one instance rate.
     duplicates_as_seconds: (if $rate > 0 then ($e.duplicates / $rate * 10 | round / 10) else null end),
     duplicates_bound: $bound, rate_per_instance: $rate,
     consistent: ($e.duplicates <= $bound), zero_gaps: ($e.gaps == 0 and $e.covered == $count)}' <<<"$ev")"
echo "$summary" | jq . >"$BASE.json"

# ---- Results file
prediction() {
  case "$VARIANT" in
    stop) echo "lab-consumer-1 commits and leaves at t = $STOP_AT s: its 3 partitions move to -0 within one rebalance round (seconds). -0 then drains all 6 at its own rate, so the moved partitions' lag stops falling only for that round. Duplicates ≈ 0 (close() commits what was processed), gaps 0. At t = $RESTART_AT s cooperative-sticky moves 3 partitions back without revoking the others." ;;
    pause) echo "lab-consumer-1 keeps its 3 partitions (no rebalance): their lag stays flat while -0 drains its own 3. At t = $RESTART_AT s it resumes where it stopped. No move, duplicates 0, gaps 0." ;;
    crash) echo "lab-consumer-1 exits without leaving or committing: its partitions stay assigned to a dead member until session.timeout.ms (45 s) expires, so their lag stops falling. When it starts again at t = $RESTART_AT s as a new member, the rebalance still waits for the old member's eviction. The new owner reprocesses from the last auto-commit: up to one interval (5 s ≈ $((rate * 5)) records) of duplicates; gaps 0." ;;
    static) echo "lab-consumer-1 crashes as a static member: the coordinator keeps its partitions for it (no rebalance). Started again at t = $RESTART_AT s, within session.timeout.ms, it gets the same partitions back$([[ "$PROTOCOL" == consumer ]] && echo " (KIP-848: only once the old member's session expired; until then the broker refuses the instance id)"): the partitions never move. It reprocesses its own records since the last auto-commit; gaps 0." ;;
  esac
}
{
  echo "# G6: stop one of two consumers ($VARIANT, $PROTOCOL protocol, $XP_UTC)"
  echo
  echo "Generated by \`experiments/G6.sh\` (DESIGN §11.1). Steps use the script's clock; the timeline's times are the"
  echo "cluster's, both as seconds since the consumers' start."
  echo
  echo "## Prediction"
  echo
  prediction
  echo
  echo "## Parameters"
  echo
  echo "| | |"
  echo "|---|---|"
  echo "| Topic | \`$TOPIC\`: 6 partitions, $COUNT events (run \`$RUN\`, seed $SEED, pace max), log end $high |"
  echo "| Group | \`$GROUP\` |"
  echo "| Consumers | lab-consumer-0 and -1: $PROTOCOL protocol ($([[ "$PROTOCOL" == classic ]] && echo "cooperative-sticky" || echo "the broker assigns")), auto-commit every $((AUTO_COMMIT_MS / 1000)) s, $DELAY_MS ms per record (≈ $rate events/s each), static membership $([[ "$VARIANT" == static ]] && echo on || echo off) |"
  echo "| Variant | $VARIANT lab-consumer-1 at t = $STOP_AT s, start it at t = $RESTART_AT s |"
  echo "| Effective spec | \`$(jq -c 'del(.state)' <<<"$spec_applied")\` |"
  echo "| Console | $EX11_CONSOLE_URL as $(console_user admin) |"
  echo
  echo "## Steps"
  echo
  echo "| t (s) | UTC | Step |"
  echo "|---|---|---|"
  for s in "${STEPS[@]}"; do
    ms="${s%%|*}"
    echo "| $(t_of_ms "$ms") | $(date -u -d "@$((ms / 1000))" +%H:%M:%S) | ${s#*|} |"
  done
  echo
  echo "## Observations"
  echo
  jq -r '"| Published | Processed (with duplicates) | Distinct offsets | Duplicates | Gaps | Moved by the action | Longest reassignment |",
    "|---|---|---|---|---|---|---|",
    "| \(.published) | \(.processed) | \(.covered) | \(.duplicates) | \(.gaps) | \(.moved_by_action | map(tostring) | join(", ") | if . == "" then "none" else . end) | \(.reassignment_s // "–") s |"' \
    "$BASE.json"
  echo
  echo "### Reassignments"
  echo
  echo "Every move of a partition between instances: the initial cooperative hand-over, the action, the restart."
  echo
  echo "| Partition | From → to | Released by | Released at (t) | Assigned at (t) | Seconds |"
  echo "|---|---|---|---|---|---|"
  jq -r --arg t0 "$t0c" "$JQ_T"'.evidence.partitions[] as $p | $p.moves[]
    | "| \($p.partition) | \(.from) → \(.to) | \(.released_by) | \(.released_at | t($t0)) | \(.assigned_at | t($t0)) | \(.seconds) |"' <<<"$ev"
  echo
  echo "### Lag per partition"
  echo
  echo "Sampled every ${XP_LAG_EVERY} s from the console's group view (log end − committed; CSV: \`$(basename "$CSV")\`)."
  echo
  echo "| Partition | Owners | Lag curve | Max | At t = $STOP_AT s | At t = $RESTART_AT s | Drained at (t) |"
  echo "|---|---|---|---|---|---|---|"
  for p in 0 1 2 3 4 5; do
    rows="$(awk -F, -v p="$p" 'NR > 1 && $2 == p' "$CSV")"
    [[ -n "$rows" ]] || { echo "| $p | – | – | – | – | – | – |"; continue; }
    owners="$(cut -d, -f6 <<<"$rows" | awk 'NF && $0 != last { printf "%s%s", (n++ ? " → " : ""), $0; last = $0 }' | sed 's/lab-consumer-/#/g')"
    curve="$(xp_sparkline "$(cut -d, -f3 <<<"$rows" | tr '\n' ' ')")"
    # Drained: the start of the final run of zeros.
    stats="$(awk -F, -v s="$STOP_AT" -v r="$RESTART_AT" '
      { t = $1 + 0; l = $3 + 0; if (l > max) max = l
        if (t <= s) at_s = l; if (t <= r) at_r = l
        if (l > 0) drained = ""; else if (drained == "") drained = $1 }
      END { printf "%d | %s | %s | %s", max, (at_s == "" ? "–" : at_s), (at_r == "" ? "–" : at_r), (drained == "" ? "–" : drained) }' <<<"$rows")"
    echo "| $p | $owners | \`$curve\` | $stats |"
  done
  echo
  echo "### Duplicates and gaps"
  echo
  echo "| Partition | Processed by | Duplicates | Offsets processed twice (by) | Gaps |"
  echo "|---|---|---|---|---|"
  jq -r '.evidence.partitions[] | "| \(.partition) | \(.processed_by | to_entries | map("\(.key | sub("lab-consumer-"; "#")) \(.value)") | join(", ")) | \(.duplicates) | \(.overlaps | map("\(.first)–\(.last) (\(.instances | map(sub("lab-consumer-"; "#")) | join("+")))") | join("; ") | if . == "" then "–" else . end) | \(.gaps)\(if .gaps > 0 then " (" + (.missing | map("\(.first)–\(.last)") | join(", ")) + ")" else "" end) |"' <<<"$ev"
  echo
  echo "### Timeline"
  echo
  echo "Assignments, commits and actions of the group (the cluster's clock)."
  echo
  echo "| t (s) | Instance | Event | Details |"
  echo "|---|---|---|---|"
  jq -r --arg t0 "$t0c" "$JQ_T"'.events[]
    | (.details // {}) as $d
    | "| \(.at | t($t0)) | \(.instance) | \(.kind) | \(
        if .kind == "committed" then ($d.offsets | map("p\(.partition)@\(.offset)") | join(" "))
        elif .kind == "lab-action" then "\($d.action) \($d.target) \($d.spec // {} | tojson)"
        elif .kind == "marker" then $d.label
        elif $d.partitions != null then "[\($d.partitions | map(.partition) | join(","))]\(if $d.reason then " " + ($d.reason | tostring) else "" end)"
        else ($d.error // $d.protocol // "" | tostring) end) |"' <<<"$tl"
  echo
  echo "### Check"
  echo
  jq -r '"* Zero gaps: \(if .zero_gaps then "yes" else "**no**" end) (\(.gaps) offsets never processed; \(.covered) of \(.published) distinct offsets processed).",
    "* Duplicates consistent with the variant: \(if .consistent then "yes" else "**no**" end): \(.duplicates), expected at most \(.duplicates_bound)\(if .crashed_at != null and .duplicates_as_seconds != null then ", that is ≈ \(.duplicates_as_seconds) s of lab-consumer-1'"'"'s work after its last commit (at \(.rate_per_instance) records/s): the crash came that long after an auto-commit" else "" end).",
    (if .complete then empty else "* The console'"'"'s timeline buffer didn'"'"'t reach back to the group'"'"'s join: the evidence may be incomplete." end)' "$BASE.json"
  echo
  echo "## Explanation"
  echo
  echo "_Yours. Prompts:_"
  echo
  echo "* Why did a stop move partitions within a rebalance round, and a crash only after \`session.timeout.ms\`?"
  echo "* Why did lag grow only on the moved (or paused) partitions?"
  echo "* Where did each duplicate come from (the offsets processed twice, and by whom)? What would \`commit: after\` or static membership change?"
  echo "* Cooperative-sticky moved 3 partitions back at the restart; what would an eager assignor (range) have revoked first (G3)?"
  echo
  echo "## Production takeaway"
  echo
  echo "_Yours. Prompts: graceful shutdown (close() on SIGTERM), \`session.timeout.ms\` versus detection time, static membership for rolling restarts, idempotent processing for the duplicates a crash leaves._"
} >"$BASE.md"

ex_ok "results: $BASE.md ($(basename "$CSV"), $(basename "$BASE.json"))"
jq -c '{duplicates, gaps, moved, reassignment_s, consistent, zero_gaps}' "$BASE.json" >&2
jq -e '.zero_gaps and .consistent' "$BASE.json" >/dev/null
