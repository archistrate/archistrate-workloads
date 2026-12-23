# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by the experiment scripts
# shellcheck disable=SC2016  # jq programs and Markdown: their $variables and backticks aren't the shell's
# ---------------------------------------------------------------------------
# experiments/framework.sh: what the K.6 experiments share, on top of lib.sh's
# levers (G6 predates it and writes its own results file).
#
# An experiment collects evidence as JSON and states each claim as a jq
# predicate over it, so the check, the observed value and the results file
# can't disagree.
#
#   xp_options "<VAR...>" "$@"   --var value, --keep, --help
#   xp_begin <id> <title>        sign in, start the results file and the clock
#   xp_clock                     restart the clock where the experiment proper begins
#   xp_predict / xp_why / xp_takeaway / xp_book <text>
#   xp_param <name> <value>
#   xp_defer <command> <args...> restore: run on exit, last first, also after a failure
#   xp_value <key> <json>        evidence; the summary <UTC>.json holds all of it
#   xp_check <claim> <jq predicate> <jq observed>   an assertion on that evidence
#   xp_observe                   Markdown from stdin into Observations
#   xp_finish                    write the files; exit status 0 only if every check held
#
#   xp_topic / xp_publish / xp_audit                 scratch topics, bounded runs, ex11-lab audit
#   xp_idle / xp_members / xp_drain / xp_events      lab consumers and their timeline
#   xp_comp / xp_set / xp_comp_until / xp_market_day live components (restored on exit)
#   xp_lab <identity> <ex11-lab args...>             an instrument's RESULT, as JSON
#   xp_isolate / xp_rejoin <pod>                     cut a pod off the network
#   xp_quota <bytes/s per broker | null>             a client quota on market-sim's principal
#   xp_sink_replay                                   a second lake-sink into its own prefix
#   xp_spark_*, xp_reconcile                         the bars stream and reconcile runs
# ---------------------------------------------------------------------------

# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# ---------------------------------------------------------------- the results file

XP_KEEP=0
XP_TITLE="" XP_PREDICTION="" XP_WHY="" XP_TAKEAWAY="" XP_BOOK=""
XP_PARAMS=() XP_CHECKS=() XP_DEFERRED=()
XP_FAILED=0
XP_SEP=$'\x1f'

xp_options() { # "<VAR...>" "$@": --count 1000 sets COUNT if the script lists it
  local allowed=" $1 " name; shift
  while (( $# )); do
    case "$1" in
      --keep) XP_KEEP=1; shift ;;
      -h|--help) awk 'NR > 1 { if (!/^#/ || /^# shellcheck/) exit; sub(/^# ?/, ""); print }' "$0"; exit 0 ;;
      --*)
        name="${1#--}"; name="${name//-/_}"; name="${name^^}"
        [[ "$allowed" == *" $name "* ]] || ex_die "unknown option $1 (--help)"
        (( $# > 1 )) || ex_die "$1 needs a value"
        printf -v "$name" '%s' "$2"; shift 2 ;;
      *) ex_die "unknown argument $1 (--help)" ;;
    esac
  done
}

xp_defer() { # <command> <args...>
  local IFS="$XP_SEP"
  XP_DEFERRED+=("$*")
}
xp_exit() {
  local status=$? i cmd=()
  set +e
  (( status == 0 || XP_FAILED > 0 )) || printf '%s: stopped before its end (status %s)\n' "$XP_ID" "$status" >&2
  xp_lag_stop
  trap '' INT TERM # a second Ctrl-C must not stop the repair
  (( ${#XP_DEFERRED[@]} == 0 )) || ex_log "Restoring what the experiment changed"
  for (( i = ${#XP_DEFERRED[@]} - 1; i >= 0; i-- )); do
    IFS="$XP_SEP" read -r -a cmd <<<"${XP_DEFERRED[i]}"
    "${cmd[@]}" >/dev/null 2>&1 || { sleep 10; "${cmd[@]}" >/dev/null 2>&1; } || ex_warn "restore step failed: ${cmd[*]}"
  done
  xp_cleanup
  exit "$status"
}

xp_begin() { # <id> <title>
  xp_init "$1"
  XP_TITLE="$2"
  XP_BASE="$XP_OUT/$XP_UTC"
  XP_SLUG="${1,,}-$XP_UTC"
  XP_EVIDENCE="$XP_JAR/evidence.json"
  XP_NOTES="$XP_JAR/observations.md"
  echo '{}' >"$XP_EVIDENCE"
  : >"$XP_NOTES"
  trap xp_exit EXIT
  xp_t0
  # The timeline is read from a minute before: the cluster's clock may lag (K.4a).
  XP_SINCE="$(date -u -d "@$(( XP_T0_MS / 1000 - 60 ))" +%Y-%m-%dT%H:%M:%S.000000Z)"
  ex_log "$1: $2"
}
xp_clock() { # t = 0 is now; the steps so far were the set-up
  local i
  for i in "${!XP_STEPS[@]}"; do XP_STEPS[i]="| set-up |${XP_STEPS[i]#*s |}"; done
  xp_t0
}
xp_predict() { XP_PREDICTION="$*"; }
xp_why() { XP_WHY="$*"; }
xp_takeaway() { XP_TAKEAWAY="$*"; }
xp_book() { XP_BOOK="$*"; }
xp_param() { XP_PARAMS+=("| $1 | $2 |"); }
xp_observe() { { cat; echo; } >>"$XP_NOTES"; }

xp_value() { # <key> <json>
  [[ -n "$2" ]] || ex_die "no evidence for $1 (see the error above)."
  printf '%s' "$2" | jq -c --arg k "$1" --slurpfile all "$XP_EVIDENCE" '. as $v | $all[0] + {($k): $v}' >"$XP_EVIDENCE.new" \
    || ex_die "evidence $1 is not JSON: ${2:0:200}"
  mv "$XP_EVIDENCE.new" "$XP_EVIDENCE"
}
xp_jq() { jq -r "$1" "$XP_EVIDENCE"; }

xp_check() { # <claim> <jq predicate> <jq observed>
  local observed ok=yes
  observed="$(jq -r "$3 | if type == \"string\" then . else tojson end" "$XP_EVIDENCE" 2>&1)" || true
  if jq -e "$2" "$XP_EVIDENCE" >/dev/null 2>&1; then
    ex_ok "$1: $observed"
  else
    ok=no; XP_FAILED=$((XP_FAILED + 1))
    printf '  FAIL %s: %s\n' "$1" "$observed" >&2
  fi
  XP_CHECKS+=("$(jq -cn --arg c "$1" --arg o "$observed" --arg ok "$ok" '{claim: $c, ok: ($ok == "yes"), observed: $o}')")
}

xp_finish() {
  local checks
  checks="$(printf '%s\n' "${XP_CHECKS[@]}" | jq -sc .)"
  jq --arg id "$XP_ID" --arg utc "$XP_UTC" --arg title "$XP_TITLE" --argjson checks "$checks" \
    '{id: $id, utc: $utc, title: $title, passed: (($checks | length) > 0 and ($checks | all(.ok))), checks: $checks, evidence: .}' \
    "$XP_EVIDENCE" >"$XP_BASE.json"
  {
    printf '# %s: %s (%s)\n\n' "$XP_ID" "$XP_TITLE" "$XP_UTC"
    printf 'Generated by `experiments/%s` (DESIGN §11). *Kafka: The Definitive Guide*, 2nd ed.: %s.\n\n' "${0##*/}" "$XP_BOOK"
    printf '## Prediction\n\n%s\n\n## Parameters\n\n| | |\n|---|---|\n' "$XP_PREDICTION"
    printf '%s\n' "${XP_PARAMS[@]}"
    printf '\n## Steps\n\n| t | UTC | Step |\n|---|---|---|\n'
    printf '%s\n' "${XP_STEPS[@]}"
    printf '\n## Observations\n\n'
    cat "$XP_NOTES"
    printf '### Checks\n\n| | Claim | Observed |\n|---|---|---|\n'
    jq -r '.checks[] | "| \(if .ok then "held" else "**did not hold**" end) | \(.claim) | \(.observed | gsub("\\|"; "/")) |"' "$XP_BASE.json"
    printf '\nThe evidence behind each check is in `%s.json`.\n' "$XP_UTC"
    printf '\n## Explanation\n\n_Yours. Prompts:_ %s\n\n## Production takeaway\n\n_Yours. Prompt:_ %s\n' "$XP_WHY" "$XP_TAKEAWAY"
  } >"$XP_BASE.md"
  ex_ok "results: $XP_BASE.md"
  (( XP_FAILED == 0 )) || { printf '%s: %s check(s) did not hold\n' "$XP_ID" "$XP_FAILED" >&2; exit 1; }
}

# ---------------------------------------------------------------- instruments, topics, runs

xp_lab() { # <identity> <ex11-lab args...>: the RESULT line's JSON
  local out json
  out="$(lab "$@")" || { printf '%s\n' "$out" >&2; return 1; }
  json="$(sed -n 's/^ *RESULT //p' <<<"$out")"
  [[ -n "$json" ]] || { printf '%s\n' "$out" >&2; return 1; }
  printf '%s\n' "$json"
}
xp_audit() { xp_lab lab audit --topic "$@"; } # <topic> [--read-uncommitted]

xp_topic() { # <suffix> <partitions> [retention MiB]: ex11.scratch.<id>-<UTC><suffix> in $XP_TOPIC, deleted on exit
  XP_TOPIC="ex11.scratch.$XP_SLUG$1"
  xp_topic_create "$XP_TOPIC" "$2" "${3:-1}" || ex_die "creating $XP_TOPIC failed (the scratch budget? GET /api/scratch)."
  (( XP_KEEP )) || xp_defer xp_topic_delete "$XP_TOPIC"
}

xp_publish() { # <run suffix> <topic> <count> <spec json> [seconds]: wait for the end; its state in $XP_RUN_STATE
  xp_publish_start "$1" "$2" "$3" "$4"
  XP_RUN_STATE="$(xp_run_wait "$XP_SLUG$1" "${5:-300}")" || ex_die "run $XP_SLUG$1 didn't finish."
}
xp_publish_start() { # the same, without waiting
  xp_run "$XP_SLUG$1" "$(jq -cn --arg t "$2" --argjson c "$3" --argjson s "$4" '{count: $c, target: $t} + $s')" \
    || ex_die "starting run $XP_SLUG$1 failed."
}

# ---------------------------------------------------------------- lab consumers

xp_idle() { # <n...>: the instances are in no group; their overrides are reset on exit
  local n phase
  for n in "$@"; do
    phase="$(xp_consumer_status "$n" .phase)" || ex_die "lab-consumer-$n reports no status: is StatefulSet lab-consumer up?"
    [[ "$phase" == stopped || "$phase" == crashed ]] \
      || ex_die "lab-consumer-$n is $phase: stop it first (Lab area, or reset its overrides)."
    xp_consumer_reset "$n" >/dev/null || ex_die "resetting lab-consumer-$n failed."
  done
  (( XP_KEEP )) || xp_defer xp_release "$@"
}
xp_release() { # <n...>: back to the shared spec (stopped), and out of their groups
  local n
  for n in "$@"; do xp_consumer_reset "$n" >/dev/null 2>&1; done
  xp_phase_until 60 "stopped crashed" "$@"
}
xp_phase_until() { # <seconds> "<phases>" <n...>: every instance is in sync and in one of the phases
  local deadline=$((SECONDS + $1)) phases="$2" n s; shift 2
  for n in "$@"; do
    until s="$(xp_consumer_status "$n" 'select(.in_sync) | .phase' 2>/dev/null)" && [[ " $phases " == *" $s "* ]]; do
      (( SECONDS < deadline )) || { printf '    lab-consumer-%s: still %s, not %s\n' "$n" "${s:-out of sync}" "$phases" >&2; return 1; }
      sleep 1
    done
  done
}

xp_members() { # <group> <members with partitions> [seconds]
  local deadline=$((SECONDS + ${3:-120})) n
  until n="$(xp_group "$1" '[.group.members[] | select((.assignment | length) > 0)] | length' 2>/dev/null)" && [[ "$n" == "$2" ]]; do
    (( SECONDS < deadline )) || { printf '    %s: %s members with partitions, not %s\n' "$1" "${n:-0}" "$2" >&2; return 1; }
    sleep 1
  done
}
xp_left() { # <group> <topic>: records of the topic the group hasn't committed
  local ends
  ends="$(xp_get "/topics/$2" '[.partitions[] | {p: .id, start: .log_start_offset, end: .log_end_offset}]')" || return 1
  xp_group "$1" . | jq --argjson e "$ends" --arg t "$2" '[.partitions[] | select(.topic == $t)] as $c
    | $e | map(. as $x | .end - ([$c[] | select(.partition == $x.p) | .committed // $x.start] | first // $x.start)) | add // 0'
}
xp_drain() { # <group> <topic> [seconds]: the group committed every partition's log end
  local deadline=$((SECONDS + ${3:-600})) left="?"
  while (( SECONDS < deadline )); do
    if left="$(xp_left "$1" "$2" 2>/dev/null)" && [[ "$left" =~ ^-?[0-9]+$ ]] && (( left <= 0 )); then
      sleep 3 # the last processed ranges and commit callbacks reach the timeline
      return 0
    fi
    sleep 2
  done
  printf '    %s: %s records left after %ss\n' "$1" "$left" "${3:-600}" >&2
  return 1
}
xp_events() { # <group> [kinds]: the group's timeline since the start, oldest first
  xp_get "/lab/timeline?group=$1&since=$XP_SINCE&limit=5000${2:+&kind=$2}" .events
}
# The jq the scripts share: a timeline time in ms, one decimal.
XP_JQ='def ms: (.[0:19] + "Z" | fromdateiso8601) * 1000 + (.[20:23] | tonumber); def r1: . * 10 | round / 10;'

xp_drained_at() { # <csv>: {"<partition>": t} of the start of each final run of zeros
  awk -F, 'NR > 1 { if ($3 + 0 > 0) d[$2] = ""; else if (d[$2] == "") d[$2] = $1 }
    END { printf "{"; for (p in d) if (d[p] != "") printf "%s\"%s\": %s", (n++ ? ", " : ""), p, d[p]; print "}" }' "$1"
}
xp_lag_table() { # <csv>: the lag curve per partition, as Markdown
  local p drained owners curve max
  drained="$(xp_drained_at "$1")"
  echo "| Partition | Owners | Lag (every ${XP_LAG_EVERY} s) | Max | Drained at |"
  echo "|---|---|---|---|---|"
  while read -r p; do
    owners="$(awk -F, -v p="$p" 'NR > 1 && $2 == p && $6 != "" && $6 != last { printf "%s%s", (n++ ? " → " : ""), $6; last = $6 }' "$1")"
    curve="$(awk -F, -v p="$p" 'NR > 1 && $2 == p { printf "%d ", $3 }' "$1")"
    max="$(awk -F, -v p="$p" 'NR > 1 && $2 == p && $3 + 0 > m { m = $3 + 0 } END { print m + 0 }' "$1")"
    curve="$(xp_sparkline "$curve")"
    echo "| $p | ${owners//lab-consumer-/#} | \`$curve\` | $max | $(jq -r --arg p "$p" '.[$p] // "–"' <<<"$drained") |"
  done < <(awk -F, 'NR > 1 { print $2 }' "$1" | sort -nu)
}

# ---------------------------------------------------------------- live components

xp_comp() { xp_get /lab ".components[] | select(.name == \"$1\") | ${2:-.}"; }
xp_comp_until() { # <component> <seconds> <jq predicate>
  local deadline=$((SECONDS + $2))
  while (( SECONDS < deadline )); do
    xp_comp "$1" "$3" >/dev/null 2>&1 && return 0
    sleep 2
  done
  printf '    %s: not reached in %ss: %s\n' "$1" "$2" "$(xp_comp "$1" '{generation, instances, spark}' 2>/dev/null | jq -c . | head -c 600)" >&2
  return 1
}
xp_patch() { # <component> <spec json>: with the typed confirmation, and applied
  xp_send PATCH "/lab/$1" "$(jq -cn --argjson s "$2" --arg c "$1" '{spec: $s, confirm: $c}')" || return 1
  [[ "$1" == spark-bars ]] || xp_comp_until "$1" 60 '.instances[0].in_sync'
}
xp_set() { # <component> <spec json>: xp_patch, and on exit the fields get their previous values back
  local before undo
  before="$(xp_comp "$1" '.control.spec // {}')" || ex_die "component $1 isn't in the Lab."
  undo="$(jq -c --argjson b "$before" 'with_entries(.key as $k | .value = (if ($b | has($k)) then $b[$k] else null end))' <<<"$2")"
  xp_defer xp_patch "$1" "$undo"
  xp_patch "$1" "$2" || ex_die "changing $1 failed."
}
xp_market_day() { # <seconds>: a simulated day with at least that much wall time left
  local deadline=$((SECONDS + 2700))
  ex_log "Waiting for a simulated day with $1 s left"
  # A session is 23,400 simulated seconds.
  while (( SECONDS < deadline )); do
    xp_comp market-sim ".instances[0] | .phase == \"running\" and .age_s < 30
      and (23400 - .position.step) / .effective.speed > $1" >/dev/null 2>&1 && return 0
    sleep 10
  done
  ex_die "no simulated day with $1 s left within 45 minutes."
}

xp_pod_uid() { kubectl -n "$EX_NAMESPACE" get pod "$1" -o jsonpath='{.metadata.uid}'; }
xp_pod_back() { # <pod> <old uid> [seconds]: a new pod of that name, Ready
  local deadline=$((SECONDS + ${3:-180})) s
  while (( SECONDS < deadline )); do
    s="$(kubectl -n "$EX_NAMESPACE" get pod "$1" -o jsonpath='{.metadata.uid} {.status.containerStatuses[0].ready}' 2>/dev/null)" || s=""
    [[ "$s" == *" true" && "$s" != "$2 "* ]] && return 0
    sleep 2
  done
  return 1
}

xp_isolate() { # <pod>
  ex11_cut "$1" && xp_mark "pod $1 cut off the network"
}
xp_rejoin() { # <pod>
  ex11_uncut "$1" && xp_mark "pod $1 back on the network"
}

# KafkaUser spec.quotas of market-sim's principal: its runs and the live stream share it.
xp_quota() { # <producer bytes/s per broker | null>
  local quotas=null
  [[ "$1" == null ]] || quotas="{\"producerByteRate\":$1}"
  kubectl -n "$EX_KAFKA_NAMESPACE" patch kafkauser "$(client_id market-sim)" --type merge \
    -p "{\"spec\":{\"quotas\":$quotas}}" >/dev/null && ex_kafka_wait_ready kafkausers 60
}

# ---------------------------------------------------------------- a second lake-sink (D5, R1)

XP_TRADES=ex11.markets.trades.v1
# lake-sink's own pod template with another name, group and prefix. Its label
# app.kubernetes.io/name differs, so the StatefulSet doesn't adopt it.
xp_sink_start() { # <group> <prefix> [true: wall-clock rotation]
  kubectl -n "$EX_NAMESPACE" get statefulset lake-sink -o json \
    | jq --arg g "$1" --arg p "$2" --arg w "${3:-false}" --arg l "$EX_NAME_LABEL" --arg n "$EX_NAME" '
      {apiVersion: "v1", kind: "Pod",
       metadata: {name: "lake-sink-replay", namespace: .metadata.namespace,
                  labels: {"app.kubernetes.io/name": "lake-sink-replay", ($l): $n}},
       spec: (.spec.template.spec | .restartPolicy = "Never" | .containers[0].env += [
         {name: "EX11_GROUP", value: $g}, {name: "EX11_RAW_PREFIX", value: $p}, {name: "EX11_ROTATE_WALL_CLOCK", value: $w}])}' \
    | kubectl apply -f - >/dev/null
}
xp_sink_stop() { kubectl -n "$EX_NAMESPACE" delete pod lake-sink-replay --ignore-not-found --wait=true --timeout=90s >/dev/null; }

# A new rotation applies from the next batch: wait until the batches opened before the change are committed.
xp_sink_rotation() { # <seconds>
  local ends deadline
  ends="$(xp_get "/topics/$XP_TRADES" '[.partitions[] | {key: (.id | tostring), value: .log_end_offset}] | from_entries' | jq -c .)" || return 1
  xp_set lake-sink "{\"rotate_s\":$1}"
  deadline=$((SECONDS + 660)) # a 5-minute batch, and a night in between
  until xp_sink_committed | jq -e --argjson e "$ends" 'length == 6 and all(to_entries[]; .value >= $e[.key])' >/dev/null 2>&1; do
    (( SECONDS < deadline )) || return 1
    sleep 5
  done
}

# A group per replay: the sink is a static member, so a group it left stays occupied for its session timeout.
xp_sink_replay() { # <group> <prefix> <from RFC 3339> <until: {"<partition>": offset}> [true]
  local deadline=$((SECONDS + 420)) got=""
  xp_lab lake-sink reset-group --group "$1" --topic "$XP_TRADES" --timestamp "$3" >/dev/null || return 1
  xp_sink_start "$1" "$2" "${5:-false}" || return 1
  while (( SECONDS < deadline )); do
    got="$(xp_group "$1" . 2>/dev/null | jq --argjson u "$4" 'all(.partitions[]; (.committed // -1) >= $u[.partition | tostring])')" || got=""
    [[ "$got" == true ]] && break
    sleep 3
  done
  xp_sink_stop
  [[ "$got" == true ]]
}
xp_lake_objects() { # <prefix ending in />: every object below it, with its name relative to the prefix
  local todo=("$1") p token out="[]"
  while (( ${#todo[@]} )); do
    p="${todo[0]}"; todo=("${todo[@]:1}"); token=""
    while :; do
      xp_get "/lake?prefix=$p$token" >"$XP_JAR/level.json" || return 1
      out="$(jq -c --argjson o "$out" --arg p "$1" '$o + [.objects[] | select(.key | endswith(".parquet"))
        | (.key | capture("/(?<p>[0-9]+)-(?<f>[0-9]+)-(?<l>[0-9]+)\\.parquet$")) as $n
        | {name: (.key | ltrimstr($p)), size, etag, partition: ($n.p | tonumber), first: ($n.f | tonumber), last: ($n.l | tonumber)}]' \
        "$XP_JAR/level.json")"
      while read -r p; do [[ -z "$p" ]] || todo+=("$p"); done < <(jq -r '.prefixes[]' "$XP_JAR/level.json")
      token="$(jq -r '.next_token // "" | if . == "" then "" else "&token=" + @uri end' "$XP_JAR/level.json")"
      [[ -n "$token" ]] || break
      p="$(jq -r .prefix "$XP_JAR/level.json")"
    done
  done
  printf '%s\n' "$out"
}
xp_sink_committed() { # {"<partition>": offset} of the running sink
  xp_group ex11.lake-sink '[.partitions[] | {key: (.partition | tostring), value: (.committed // 0)}] | from_entries' | jq -c .
}
# Batches of one listing that share offsets without being the same batch (the rows
# of one batch may sit in two objects, one per simulated hour).
XP_JQ_OVERLAPS='def overlaps: group_by(.partition) | map((map({first, last}) | unique) as $b
  | [range(1; $b | length) | select($b[.].first <= $b[. - 1].last)] | length) | add // 0;'

# ---------------------------------------------------------------- Spark

XP_SPARK_UP='.spark.state == "RunningHealthy" and .spark.in_sync and (.spark.progress.queries.bars_1m.batches // 0) >= 2'
xp_spark_until() { xp_comp_until spark-bars "$1" "$2"; }
xp_spark_stop() {
  xp_comp spark-bars '.spark.running | not' >/dev/null 2>&1 && return 0
  xp_send POST /lab/spark-bars/stop '{"confirm":"spark-bars"}' && xp_spark_until 180 '.spark.running | not' \
    && kubectl -n "$EX_NAMESPACE" wait --for=delete pod -l ex11.lab/spark=true --timeout=180s >/dev/null 2>&1
}
xp_spark_begin() { # <spec json>: nothing of Spark runs; the spec is set (and restored, with the stream stopped, on exit)
  xp_comp spark-bars '.spark.running | not' >/dev/null || ex_die "the bars stream runs: stop it first (Lab area)."
  xp_get /lab/spark-reconcile '.active == []' >/dev/null || ex_die "a reconcile run is active: wait for it or cancel it."
  xp_set spark-bars "$1"
  xp_defer xp_spark_stop
}
xp_spark_start() { # <jq predicate to wait for, or true>
  xp_send POST /lab/spark-bars/start '{}' && xp_spark_until 600 "$XP_SPARK_UP and ($1)"
}
xp_spark_query() { # the driver's progress; now and then the console gets no answer from it in time
  local try q
  for try in 1 2 3 4 5 6; do
    q="$(xp_comp spark-bars '.spark.progress.queries.bars_1m')" && { printf '%s\n' "$q"; return 0; }
    (( try == 6 )) || sleep 5
  done
  printf '    spark-bars: no progress for 30 s\n' >&2
  return 1
}
xp_spark_table_until() { # <seconds> <jq predicate>: the driver's check of bars_1m, in $XP_TABLE
  local deadline=$((SECONDS + $1))
  while (( SECONDS < deadline )); do
    XP_TABLE="$(xp_get /lab/spark-bars/table 2>/dev/null)" && jq -e "$2" <<<"$XP_TABLE" >/dev/null && return 0
    sleep 10
  done
  printf '    bars_1m: not reached in %ss: %s\n' "$1" "$(jq -c '{rows, duplicates, dates}' <<<"$XP_TABLE" 2>/dev/null)" >&2
  return 1
}
xp_reconcile() { # <sim_date> <checkpoint>: one batch run (the stream must be stopped); its report in $XP_REPORT
  local id deadline=$((SECONDS + 900))
  xp_send POST /lab/spark-reconcile "$(jq -cn --arg d "$1" --arg c "$2" '{sim_date: $d, checkpoint: $c}')" || return 1
  id="$(jq -r .run_id <<<"$XP_SENT")"
  while (( SECONDS < deadline )); do
    if xp_get /lab/spark-reconcile >"$XP_JAR/reconcile.json" 2>/dev/null; then
      XP_REPORT="$(jq -c --arg id "$id" '.reports[] | select(.run_id == $id)' "$XP_JAR/reconcile.json")"
      jq -e --arg id "$id" 'any(.runs[]; .run_id == $id and .failed)' "$XP_JAR/reconcile.json" >/dev/null && return 1
      jq -e --arg id "$id" 'any(.runs[]; .run_id == $id and .over)' "$XP_JAR/reconcile.json" >/dev/null && [[ -n "$XP_REPORT" ]] && return 0
    fi
    sleep 10
  done
  return 1
}
