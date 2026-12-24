#!/usr/bin/env bash
# Verify example 07-ambient-agent. Positive: Argo CD owns the pipeline, a tick of the
# schedule and an event each wake the agent, and the reply to the event names it.
# Negative: a second tick of a slot and a duplicate event start no second run, a bad event
# is dead-lettered, only the waker's identity may start the agent, it may start only this
# one, and the route limits how often.
# Three agent runs per call; checks.sh says why it fits only about twice into an hour.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
[[ -n "$(client_secret waker)" ]] || ex_die "Secret $EX_NAMESPACE/client-waker not found: run $(dirname "$0")/deploy.sh first."

TMP="$(mktemp -d)"
# The extra schedule would tick on, and use up the route's limit.
trap 'eventsource_delete schedule-now || true; rm -rf "$TMP"' EXIT

# shellcheck source=checks.sh
source "$EX_DIR/checks.sh"

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
tracked() { # <group> <kind> <resource> <name>
  [[ "$(kubectl -n "$EX_NAMESPACE" get "$3" "$4" -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:$1/$2:$EX_NAMESPACE/$4" ]]
}
all_tracked() {
  tracked argoproj.io EventBus eventbus.argoproj.io default \
    && tracked argoproj.io EventSource eventsources.argoproj.io alerts \
    && tracked argoproj.io EventSource eventsources.argoproj.io schedule \
    && tracked argoproj.io Sensor sensors.argoproj.io alerts \
    && tracked apps Deployment deployments.apps waker \
    && tracked networking.k8s.io NetworkPolicy networkpolicies.networking.k8s.io waker \
    && tracked api.kagent.dev Agent agents.api.kagent.dev "$AGENT"
}
session_count() { waker_sessions list | grep -c . || true; }
# sessions_grew_by <n>: since the last count. Every run is a kagent conversation of the
# waker's client.
sessions_grew_by() {
  local before="$SESSIONS"
  SESSIONS="$(session_count)"
  echo "    conversations: $before before, $SESSIONS after" >&2
  (( SESSIONS - before == $1 ))
}

ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "the pipeline, the waker and the Agent are tracked by $EX_APP" all_tracked
SESSIONS="$(session_count)"

schedule_checks
check "in kagent: all ticks together started one agent run" sessions_grew_by 1

event_checks

ex_log "In kagent"
check "one agent run for each event, also for the one that came twice" sessions_grew_by "$EVENT_RUNS"

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
