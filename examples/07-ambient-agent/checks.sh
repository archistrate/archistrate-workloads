# shellcheck shell=bash
# ---------------------------------------------------------------------------
# The part of verify.sh that needs only Kafka, Argo Events, Keycloak, agentgateway and
# something that answers like kagent: no Argo CD, Substrate or model. Sourced after
# lib.sh, with TMP set to a private directory.
#
# Cost: three agent runs, one for the schedule and two for events (one more when the
# limit's minute rolls over at the wrong moment). The calls that probe
# the route ask for a task that doesn't exist, so none of them starts a run. All of them
# count against the route's limits (4 a minute, 20 an hour): about ten calls, so
# verify.sh fits about twice into an hour.
# ---------------------------------------------------------------------------

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

RUN_ID="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"

# publish <id> <waker publish args...>: as the lab identity.
publish() {
  local id="$1"; shift
  waker_job lab publish --topic "$TOPIC" --id "$id" "$@" >"$TMP/publish" 2>&1 \
    || { sed 's/^/    /' "$TMP/publish" >&2; return 1; }
}

# logged <id> <message>: the waker's log lines with this message about this event.
logged() { waker_log | jq -c --arg id "$1" --arg m "$2" 'select(.event_id == $id and .message == $m)'; }

# wait_logged <id> <message> <count> <seconds>
wait_logged() {
  local deadline=$((SECONDS + $4))
  while (( SECONDS < deadline )); do
    (( $(logged "$1" "$2" | wc -l) >= $3 )) && return 0
    sleep 3
  done
  echo "    '$2' for $1 not logged $3 time(s) within $4s; the waker's last lines:" >&2
  waker_log | tail -5 | sed 's/^/    /' >&2
  return 1
}

# statuses <component> <waker probe args...>: the HTTP statuses of a probe, space separated.
statuses() {
  local identity="$1"; shift
  waker_job "$identity" probe "$@" >"$TMP/probe" 2>&1 || { sed 's/^/    /' "$TMP/probe" >&2; return 1; }
  jq -r .status "$TMP/probe" | paste -sd' ' -
}
answers() { # <expected> <component> <waker probe args...>
  local expected="$1" got; shift
  got="$(statuses "$@")" || return 1
  [[ "$got" == "$expected" ]] || { echo "    answered $got, expected $expected: $(tail -1 "$TMP/probe")" >&2; return 1; }
}

route_accepted() {
  kubectl -n "$ROUTE_NAMESPACE" get httproute "$ROUTE" -o json \
    | jq -e '[.status.parents[]?.conditions[]? | select(.type == "Accepted" or .type == "ResolvedRefs") | .status] | length >= 2 and all(. == "True")' >/dev/null \
    && kubectl -n "$ROUTE_NAMESPACE" get agentgatewaypolicy "$ROUTE" -o json \
      | jq -e '[.status.ancestors[]?.conditions[]? | select(.type == "Accepted" or .type == "Attached") | .status] | length >= 1 and all(. == "True")' >/dev/null
}
pipeline_ready() {
  local kind
  for kind in eventbus/default eventsources.argoproj.io/alerts sensors.argoproj.io/alerts; do
    kubectl -n "$EX_NAMESPACE" get "$kind" -o json \
      | jq -e '[.status.conditions[]? | .status] | length >= 1 and all(. == "True")' >/dev/null \
      || { echo "    $kind is not ready" >&2; return 1; }
  done
}

DUPLICATE="dup-$RUN_ID"
an_event_wakes_the_agent() {
  publish "$DUPLICATE" --copies 2 && wait_logged "$DUPLICATE" completed 1 330 || return 1
  logged "$DUPLICATE" completed | head -1 | jq -r '"    task \(.task_id) after \(.ms) ms: \(.reply | gsub("\n"; " | "))"' >&2
}
# The reply repeats the event's id, which only this event carried.
the_reply_is_about_the_event() {
  logged "$DUPLICATE" completed | head -1 | jq -e --arg id "$DUPLICATE" '.reply | contains($id)' >/dev/null
}
# Two records, two calls, one task. That kagent started one run is verify.sh's session count.
the_copy_got_the_first_run() {
  wait_logged "$DUPLICATE" completed 2 330 || return 1
  logged "$DUPLICATE" completed | jq -se 'length == 2 and (map(.task_id) | unique | length == 1)
    and (map(.message_id) | unique | length == 1) and (map(.argo_id) | unique | length == 2)' >/dev/null \
    || { logged "$DUPLICATE" completed | sed 's/^/    /' >&2; return 1; }
}

INVALID="bad-$RUN_ID"
an_invalid_event_is_dead_lettered() {
  publish "$INVALID" --raw 'not an alert' || return 1
  waker_job lab dead-letters --topic "$DEAD_LETTER_TOPIC" --ids "$INVALID" --wait 90 >"$TMP/letter" 2>&1 \
    || { sed 's/^/    /' "$TMP/letter" >&2; return 1; }
  jq -e --arg id "$INVALID" '.reason == "invalid_event" and .event.id == $id and .event.value == "not an alert"' "$TMP/letter" >/dev/null \
    || { sed 's/^/    /' "$TMP/letter" >&2; return 1; }
}

# Six calls at once: at most four pass, and an event right after them meets a used-up limit.
the_route_is_rate_limited() {
  local got
  got="$(statuses waker --url "$AGENT_URL" --times 6)" || return 1
  echo "    six calls: $got" >&2
  grep -qw 429 <<<"$got" && (( $(grep -ow 200 <<<"$got" | wc -l) <= 4 ))
}
# The route's minute is a fixed window. When it starts anew between the six calls and the
# event, nothing refuses the event and it proves nothing: once more, for one more run.
EVENT_RUNS=1 # the event of the duplicate check
a_refused_call_is_retried() {
  local try id
  for try in 1 2 3; do
    (( try == 1 )) || the_route_is_rate_limited || return 1
    id="limit-$RUN_ID-$try"
    publish "$id" && wait_logged "$id" completed 1 420 || return 1
    EVENT_RUNS=$((EVENT_RUNS + 1))
    if [[ -n "$(logged "$id" retry)" ]]; then
      logged "$id" retry | jq -r '"    try failed: \(.reason)"' >&2
      [[ "$(logged "$id" retry | jq -r .reason | sort -u)" == rate_limited ]] \
        && (( $(logged "$id" completed | wc -l) == 1 ))
      return
    fi
    echo "    the limit's minute was over before the event came" >&2
  done
  return 1
}

# The deployed schedule: ready, and its pod's own log says when it ticks next. This is
# all that is checked of the cron expression; the ticks below come from a copy.
the_schedule_is_weekly() {
  local next
  kubectl -n "$EX_NAMESPACE" get eventsources.argoproj.io schedule -o json \
    | jq -e '[.status.conditions[]? | .status] | length >= 1 and all(. == "True")' >/dev/null \
    || { echo "    eventsource/schedule is not ready" >&2; return 1; }
  next="$(eventsource_log schedule | grep 'expected next calendar event' | tail -1 \
    | grep -oE '[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:]{8} \+0000 UTC' | tail -1 || true)"
  echo "    next tick: ${next:-unknown}" >&2
  [[ -n "$next" && "$(date -u -d "${next% UTC}" '+%u %H:%M:%S')" == "1 06:00:00" ]]
}

SLOT="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
SCHEDULED="review-$SLOT"
a_tick_wakes_the_agent() {
  local deadline ticks=0
  eventsource_delete schedule-now && schedule_now "$SLOT" || return 1
  deadline=$((SECONDS + 180))
  while (( ticks < 2 && SECONDS < deadline )); do
    sleep 2
    ticks="$(eventsource_log schedule-now | grep -c 'Succeeded to publish an event' || true)"
  done
  # First of all: it ticks until it is gone.
  eventsource_delete schedule-now || return 1
  (( ticks >= 2 )) || { echo "    $ticks tick(s) within 180s" >&2; return 1; }
  wait_logged "$SCHEDULED" completed 1 330 || return 1
  logged "$SCHEDULED" completed | head -1 | jq -r '"    task \(.task_id) after \(.ms) ms: \(.reply | gsub("\n"; " | "))"' >&2
}
# Different ticks (Argo's ids differ), one task. That kagent started one run is verify.sh's
# session count.
the_other_ticks_got_that_run() {
  wait_logged "$SCHEDULED" completed 2 330 || return 1
  logged "$SCHEDULED" completed | jq -se '(map(.argo_id) | unique | length >= 2)
    and (map(.task_id) | unique | length == 1) and (map(.message_id) | unique | length == 1)' >/dev/null \
    || { logged "$SCHEDULED" completed | sed 's/^/    /' >&2; return 1; }
}

schedule_checks() {
  ex_log "From the schedule to the agent"
  check "the schedule is ready, and ticks next on a Monday at 06:00 UTC" the_schedule_is_weekly
  check "a tick, made now, wakes the agent, and its run completes" a_tick_wakes_the_agent
  check "another tick of the same slot gets the first run's task" the_other_ticks_got_that_run
}

event_checks() {
  ex_log "From the event to the agent"
  check "the platform's route to $AGENT_REF is accepted, with its policy" route_accepted
  check "EventBus, EventSource and Sensor are ready" pipeline_ready
  check "an event on $TOPIC wakes the agent, and its run completes" an_event_wakes_the_agent
  check "the agent's reply is about that event" the_reply_is_about_the_event
  check "a duplicate of the event gets the first run's task" the_copy_got_the_first_run
  check "an invalid event goes to $DEAD_LETTER_TOPIC with the reason" an_invalid_event_is_dead_lettered

  ex_log "Who may start this agent, and what the waker's identity can't do"
  check "no token: 401" answers 401 waker --url "$AGENT_URL" --anonymous
  check "another client of this example: 403" answers 403 lab --url "$AGENT_URL"
  check "the waker's token on kagent's API: 403" answers 403 waker --url "$GATEWAY_URL/api/agents"
  check "the waker's token on another agent's path: 404" answers 404 waker --url "$GATEWAY_URL/agents/kagent/any-agent"
  check "the waker's token directly on kagent's controller: no connection" \
    answers 0 waker --url "http://kagent-controller.kagent-system.svc.cluster.local:8083/agents/$AGENT_REF"
  check "another pod of the namespace calls the waker: no connection" \
    answers 0 lab --url "http://waker.$EX_NAMESPACE.svc.cluster.local:8080/wake"
  check "the waker's identity can't publish alerts" refused_publish waker
  check "the EventSource's identity can't publish alerts" refused_publish events

  ex_log "How often it may run"
  check "the route answers 429 above four calls a minute" the_route_is_rate_limited
  check "an event that meets the limit is retried until it runs, once" a_refused_call_is_retried
}

refused_publish() { # <component>
  if waker_job "$1" publish --topic "$TOPIC" --id "refused-$RUN_ID" >"$TMP/refused" 2>&1; then
    echo "    published" >&2; return 1
  fi
  grep -qiE 'authorization failed|unknown topic' "$TMP/refused" || { sed 's/^/    /' "$TMP/refused" >&2; return 1; }
}
