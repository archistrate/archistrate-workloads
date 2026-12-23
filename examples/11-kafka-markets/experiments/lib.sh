# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by the experiment scripts
# ---------------------------------------------------------------------------
# experiments/lib.sh: the levers and the evidence of DESIGN §11.1.
#
# An experiment drives the lab through the console's API as the example's
# kafka-admin throwaway user: the same calls as the Lab area, so every action is
# audited (ex11.lab.audit.v1) and marked on the timeline (ex11.lab.events.v1).
# Levers that aren't Lab actions (a pod deleted with kubectl) post a marker.
#
#   xp_init <id>                 sign in; xp_t0 starts the experiment's clock
#   xp_get <path> [jq]           GET /api<path> (reads are retried)
#   xp_send <method> <path> <json>
#                                a change; the answer in $XP_SENT, fails on non-2xx
#   xp_step <text>               a step of the results file (t, wall clock)
#   xp_mark <label>              a marker on the timeline
#   xp_topic_create <name> <partitions> [retention MiB]   a scratch topic
#   xp_topic_delete <name>
#   xp_run <id> <spec json>      a bounded run of market-sim ("Publish N events")
#   xp_run_wait <id> <seconds>   until it is done; its state record on stdout
#   xp_consumer <n> <spec json>  merge into lab-consumer-<n>'s overrides
#   xp_consumer_reset <n>        tombstone its overrides (the shared spec applies)
#   xp_group <group> [jq]        the console's group view (members, lag per partition)
#   xp_lag_start <group> <csv>   sample lag per partition every XP_LAG_EVERY s (★ 2)
#   xp_lag_stop
#   xp_evidence <group> <topic>  the timeline's analysis of the group (DESIGN §7.5)
#   xp_kill_pod <pod>            crash a pod: cut off the network, then deleted; marked
#   xp_sparkline <values...>     ▁▂▃▄▅▆▇█ of the values (the lag curves in Markdown)
#
#   XP_RESULTS   results directory (★ experiments/results); files <id>/<UTC>.{md,csv,json}
# ---------------------------------------------------------------------------

XP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib.sh
source "$XP_DIR/../lib.sh"

: "${XP_RESULTS:=$XP_DIR/results}"
: "${XP_LAG_EVERY:=2}"
# A connection to the remote kind host's gateway sometimes stalls in its connect
# phase (K.4a): fail it after 10 s; reads are retried.
: "${EX_OIDC_CURL:=--connect-timeout 10}"

XP_JAR=""
XP_LAG_PID=""
XP_STEPS=()
XP_T0_MS=""
XP_SENT=""

xp_ms() { date +%s%3N; }
xp_utc() { date -u +%Y-%m-%dT%H:%M:%S.%6NZ; }
# The experiment's clock: seconds since xp_t0 (one decimal).
xp_t() { awk -v now="$(xp_ms)" -v t0="${XP_T0_MS:-$(xp_ms)}" 'BEGIN { printf "%.1f", (now - t0) / 1000 }'; }

xp_cleanup() {
  if [[ -n "$XP_LAG_PID" ]]; then kill "$XP_LAG_PID" 2>/dev/null || true; fi
  if [[ -n "$XP_JAR" ]]; then rm -rf "$XP_JAR"; fi
}

xp_init() {
  XP_ID="$1"
  ex_guard
  ex_require jq curl awk
  XP_UTC="$(date -u +%Y%m%dt%H%M%Sz)"
  XP_OUT="$XP_RESULTS/$XP_ID"
  mkdir -p "$XP_OUT"
  XP_JAR="$(mktemp -d)"
  trap xp_cleanup EXIT
  local user status try
  user="$(console_user admin)"
  for try in 1 2 3; do # a sign-in only starts a session: retried when the remote kind host didn't answer
    status="$(ex_oidc_browser "$EX11_CONSOLE_URL" "$user" "$(console_password admin)" "$XP_JAR/admin")" \
      || status=000
    [[ "${status##*$'\n'}" == 000 ]] || break
    printf '    signing in: no connection (attempt %s of 3)\n' "$try" >&2
    rm -f "$XP_JAR/admin"
    sleep 3
  done
  [[ "${status##*$'\n'}" == 200 ]] || ex_die "signing in as $user at $EX11_CONSOLE_URL failed (HTTP $status): run deploy.sh first."
  [[ "$(xp_get /me '.admin')" == true ]] || ex_die "$user is not kafka-admin."
  ex_ok "signed in as $user ($EX11_CONSOLE_URL)"
}

xp_t0() { XP_T0_MS="$(xp_ms)"; }

xp_get() { # <path> [jq filter]
  local status try out=0 body="$XP_JAR/body.$BASHPID" # the lag sampler reads at the same time
  for try in 1 2 3; do
    status="$(ex_oidc_get "$EX11_CONSOLE_URL/api$1" "$XP_JAR/admin" "$body")"
    status="${status##*$'\n'}"
    [[ "$status" == 000 ]] || break
    printf '    GET /api%s: no connection (attempt %s of 3)\n' "$1" "$try" >&2
    sleep 3
  done
  if [[ "$status" == 200 ]]; then
    jq -er "${2:-.}" "$body" || out=$?
  else
    printf '    GET /api%s: HTTP %s %s\n' "$1" "$status" "$(head -c 300 "$body" 2>/dev/null)" >&2
    out=1
  fi
  rm -f "$body"
  return "$out"
}

xp_send() { # <method> <path> <json>: retried only if the request was never sent (no connection to the gateway)
  local out status sent try
  for try in 1 2 3; do
    rm -f "$XP_JAR/sent"
    out="$(_ex_oidc_curl -c "$XP_JAR/admin" -b "$XP_JAR/admin" -X "$1" -H 'Accept: application/json' \
      -H 'Content-Type: application/json' -H 'X-Requested-By: kafka-console' --data "$3" \
      -o "$XP_JAR/sent" -w '%{http_code} %{size_request}\n' "$EX11_CONSOLE_URL/api$2" || true)"
    out="${out##*$'\n'}"
    status="${out%% *}" sent="${out##* }"
    [[ -n "$status" ]] || status=000
    [[ "$status" == 000 && "${sent:-0}" == 0 ]] || break
    printf '    %s /api%s: no connection (attempt %s of 3)\n' "$1" "$2" "$try" >&2
    sleep 3
  done
  XP_SENT="$(cat "$XP_JAR/sent" 2>/dev/null || true)"
  [[ "$status" == 2* ]] || { printf '    %s /api%s: HTTP %s %s\n' "$1" "$2" "$status" "${XP_SENT:0:300}" >&2; return 1; }
}

xp_step() { # <text>
  local t wall
  t="$(xp_t)"
  wall="$(xp_utc)"
  XP_STEPS+=("| ${t} s | ${wall:11:12} | $* |")
  ex_log "t=${t}s  $*"
}

xp_mark() { xp_send POST /lab/markers "$(jq -cn --arg l "$1" '{label: $l}')"; }

xp_topic_create() { # <name> <partitions> [retention MiB]
  xp_send POST /topics "$(jq -cn --arg n "$1" --argjson p "$2" --arg r "$(( ${3:-1} << 20 ))" \
    '{name: $n, partitions: $p, configs: {"retention.bytes": $r}}')"
}

xp_topic_delete() { xp_send DELETE "/topics/$1" "$(jq -cn --arg n "$1" '{confirm: $n}')"; }

xp_run() { # <id> <spec json>
  xp_send POST /lab/runs "$(jq -cn --arg id "$1" --argjson s "$2" '{id: $id, spec: $s}')"
}

xp_run_wait() { # <id> <seconds>
  local deadline=$((SECONDS + $2)) r phase
  while :; do
    r="$(xp_get /lab ".runs[] | select(.id == \"$1\")" 2>/dev/null)" || r="{}"
    phase="$(jq -r '.state.phase // "pending"' <<<"$r")"
    case "$phase" in
      done) jq -c '.state' <<<"$r"; return 0 ;;
      failed|cancelled) printf '    run %s: %s %s\n' "$1" "$phase" "$(jq -r '.state.message // ""' <<<"$r")" >&2; return 1 ;;
    esac
    (( SECONDS < deadline )) || { printf '    run %s: still %s after %ss\n' "$1" "$phase" "$2" >&2; return 1; }
    sleep 2
  done
}

xp_consumer() { # <n> <spec json>
  xp_send PATCH "/lab/lab-consumer/instances/$1" "$(jq -cn --argjson s "$2" '{spec: $s}')"
}

xp_consumer_reset() { xp_send DELETE "/lab/lab-consumer/instances/$1" '{}'; }

xp_consumer_status() { # <n> [jq]: the instance's status in the Lab view
  xp_get /lab ".components[] | select(.name == \"lab-consumer\") | .instances[] | select(.ordinal == $1) | ${2:-.}"
}

xp_group() { xp_get "/groups/$1" "${2:-.}"; }

# Lag samples: t_s,partition,lag,committed,log_end,owner (owner = the member's client.id = the instance).
xp_lag_start() { # <group> <csv>
  local group="$1" csv="$2"
  echo "t_s,partition,lag,committed,log_end,owner" >"$csv"
  (
    trap - EXIT
    while kill -0 "$$" 2>/dev/null; do # $$ is the script, also in here
      t="$(xp_t)"
      if body="$(xp_group "$group" '.partitions' 2>/dev/null)"; then
        jq -r --arg t "$t" '.[] | [$t, .partition, (.lag // .log_end // ""), (.committed // ""), (.log_end // ""), (.client_id // "")]
          | map(tostring) | join(",")' <<<"$body" >>"$csv" || true
      fi
      sleep "$XP_LAG_EVERY"
    done
  ) &
  XP_LAG_PID=$!
}

xp_lag_stop() {
  if [[ -n "$XP_LAG_PID" ]]; then kill "$XP_LAG_PID" 2>/dev/null || true; fi
  XP_LAG_PID=""
}

xp_evidence() { xp_get "/lab/evidence?group=$1&topic=$2"; }

xp_kill_pod() { # <pod>: the marker carries the moment of the cut
  ex11_cut "$1" && xp_mark "pod $1 killed" && ex11_kill_pod "$1"
}

xp_sparkline() { # <values...>: one block per value, scaled to the largest
  awk 'BEGIN { split("▁ ▂ ▃ ▄ ▅ ▆ ▇ █", b, " ") }
    { for (i = 1; i <= NF; i++) { v[i] = $i; if ($i > max) max = $i } n = NF }
    END { for (i = 1; i <= n; i++) printf "%s", (max == 0 ? b[1] : b[1 + int(7 * v[i] / max + 0.5)]); print "" }' <<<"$*"
}
