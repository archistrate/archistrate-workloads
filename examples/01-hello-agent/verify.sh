#!/usr/bin/env bash
# Verify example 01-hello-agent: Argo CD owns a Ready Agent whose Substrate
# objects exist in atespace ex-01-hello-agent, and the throwaway user gets a
# reply through the kagent controller (positive); the controller refuses calls
# without a user token (negative). Each run starts one new session; teardown.sh
# deletes them all.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
password="$(user_password)"
[[ -n "$password" ]] || ex_die "Secret $EX_NAMESPACE/$EX_USER_SECRET not found: run $(dirname "$0")/deploy.sh first."
ex_ate_login

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
tracked() { # <group> <kind> <resource> <name>
  [[ "$(kubectl -n "$EX_NAMESPACE" get "$3" "$4" -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:$1/$2:$EX_NAMESPACE/$4" ]]
}
runtime_tracked() {
  tracked "" ServiceAccount serviceaccount "$AGENT-worker" \
    && tracked ate.dev WorkerPool workerpools.ate.dev "$AGENT" \
    && tracked api.kagent.dev Harness harnesses.api.kagent.dev "$AGENT" \
    && tracked api.kagent.dev Agent agents.api.kagent.dev "$AGENT"
}
agent_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get agents.api.kagent.dev "$AGENT" \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" == "True" ]]
}
worker_running() {
  [[ -n "$(kubectl -n "$EX_NAMESPACE" get pods --field-selector=status.phase=Running -o name)" ]]
}
REPLY_FILE="$(mktemp)"; trap 'rm -f "$REPLY_FILE"' EXIT
agent_replies() {
  ex_kagent_invoke "$AGENT_REF" "$EX_USER" "$password" \
    "Please greet me in one short sentence that contains the word hello." >"$REPLY_FILE" || { cat "$REPLY_FILE" >&2; return 1; }
  sed 's/^/    /' "$REPLY_FILE" >&2
  awk 'NR == 1 && /TASK_STATE_COMPLETED/ {s = 1} NR > 1 && tolower($0) ~ /hello/ {h = 1} END {exit !(s && h)}' "$REPLY_FILE"
}
substrate_has() { # <kind>
  local objects
  objects="$(ex_ate_agent_objects "$EX_NAMESPACE" "$AGENT")" || return 1
  grep -q "^$1 " <<<"$objects"
}
session_actor_exists() {
  local sessions id
  sessions="$(ex_kagent_sessions "$EX_USER" "$password" list "$AGENT_REF")" || return 1
  [[ -n "$sessions" ]] || { echo "    no session for $EX_USER on $AGENT_REF" >&2; return 1; }
  id="$(awk 'NR==1{print tolower($1)}' <<<"$sessions")"
  printf '    session %s -> actor session-%s\n' "$id" "$id" >&2
  ex_ate get actor "session-$id" -a "$EX_NAMESPACE" >/dev/null
}
unauthenticated_refused() { # <path>
  local code
  code="$(ex_kagent_unauthenticated "$1")" || return 1
  printf '    POST %s without a token: HTTP %s\n' "$1" "$code" >&2
  [[ "$code" == 401 ]]
}

ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "ServiceAccount, WorkerPool, Harness and Agent are tracked by $EX_APP" runtime_tracked
check "Agent $AGENT_REF is Ready (golden snapshot taken)" agent_ready
check "a worker pod runs in $EX_NAMESPACE" worker_running
check "$EX_USER (kagent-users) gets a reply from $AGENT_REF" agent_replies
check "Substrate actor template $AGENT-* exists in atespace $EX_NAMESPACE" substrate_has actor-template
check "Substrate golden tag of $AGENT exists in atespace $EX_NAMESPACE" substrate_has tag
check "the user's session runs as a Substrate actor in atespace $EX_NAMESPACE" session_actor_exists

ex_log "Negative checks (the controller must refuse calls without a user token)"
check "A2A SendMessage without a token is refused (401)" unauthenticated_refused "/agents/$AGENT_REF"
check "the session API (/mcp) without a token is refused (401)" unauthenticated_refused /mcp

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
