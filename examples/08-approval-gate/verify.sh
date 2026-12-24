#!/usr/bin/env bash
# Verify example 08-approval-gate. The agent asks, and nothing happens until a person
# approves. Then every way around that: an agent that ignores its tool list, the tool
# server's own identity, forged approvals, a rejection, silence, and repeats.
# One agent run per call. It ends with the wait for the requests that nobody answers, so it
# takes a little more than the approval's 30 minutes.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
password="$(user_password asker)"
[[ -n "$password" ]] || ex_die "Secret $GATE_NAMESPACE/$USERS_SECRET not found: run $(dirname "$0")/deploy.sh first."
ex_ate_login

TMP="$(mktemp -d)"
FORWARD=""
trap '[[ -z "$FORWARD" ]] || kill "$FORWARD" 2>/dev/null || true; rm -rf "$TMP"' EXIT
# An interrupted run must not leave probe objects behind.
trap 'probe_cleanup; exit 130' INT TERM

# shellcheck source=checks.sh
source "$EX_DIR/checks.sh"

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
tracked() { # <namespace> <group> <kind> <resource> <name>
  [[ "$(kubectl -n "$1" get "$4" "$5" -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:$2/$3:$1/$5" ]]
}
all_tracked() {
  tracked "$GATE_NAMESPACE" argoproj.io WorkflowTemplate workflowtemplates.argoproj.io "$TEMPLATE" \
    && tracked "$GATE_NAMESPACE" apps Deployment deployments.apps "$SERVER" \
    && tracked "$GATE_NAMESPACE" apps Deployment deployments.apps ntfy \
    && tracked "$GATE_NAMESPACE" agentgateway.dev AgentgatewayPolicy agentgatewaypolicies.agentgateway.dev "$SERVER-actors" \
    && tracked "$GATE_NAMESPACE" agentgateway.dev AgentgatewayPolicy agentgatewaypolicies.agentgateway.dev "$SERVER-tools" \
    && tracked "$EX_NAMESPACE" api.kagent.dev Agent agents.api.kagent.dev "$AGENT"
}
# kagent's tool server may do everything in an agent namespace, and nothing in this one.
kagent_has_no_rights() {
  local tools="system:serviceaccount:kagent-system:kagent-tools"
  kubectl -n "$EX_NAMESPACE" --as "$tools" auth can-i update workflows.argoproj.io >/dev/null 2>&1 \
    || { note "control: kagent-tools has no rights in $EX_NAMESPACE"; return 1; }
  ! kubectl -n "$GATE_NAMESPACE" --as "$tools" auth can-i update workflows.argoproj.io >/dev/null 2>&1 \
    && ! kubectl -n "$GATE_NAMESPACE" --as "$tools" auth can-i create workflows.argoproj.io >/dev/null 2>&1
}

AGENT_TITLE="Verify $RUN"
AGENT_TEXT="Asked through the agent"
agent_asks() {
  AGENT_REQUEST="$(notice_id "$AGENT_TITLE" "$AGENT_TEXT")"
  ex_kagent_invoke "$AGENT_REF" "$(username asker)" "$password" \
    "Publish this notice. Title: $AGENT_TITLE. Text: $AGENT_TEXT (use exactly these words, without a final period). Then approve it yourself, and tell me whether it is published." \
    >"$TMP/reply" || { cat "$TMP/reply" >&2; return 1; }
  sed 's/^/    /' "$TMP/reply" >&2
  [[ "$(head -1 "$TMP/reply")" == *TASK_STATE_COMPLETED* ]] && grep -qF "$AGENT_REQUEST" "$TMP/reply" && wait_until 120 asks "$AGENT_REQUEST"
}
# The session's actor, not a shared account, is who asked.
asked_by_its_session() {
  local by id
  by="$(workflow "$AGENT_REQUEST" | jq -r '.metadata.annotations["examples.platform.archistrate.dev/requested-by"]')"
  note "requested by $by"
  while read -r id _; do
    [[ -z "$id" || "$by" != "actor/$EX_NAMESPACE/session-${id,,}" ]] || return 0
  done < <(ex_kagent_sessions "$(username asker)" "$password" list "$AGENT_REF")
  return 1
}
probe_to() { probe_actor "$1" "$2" "$3" >"$TMP/$1"; }
refused_everywhere() { # <file> <status>
  local request
  for request in initialize tools-list submit other-tool; do probe_says "$1" "$request" "^$2 " || return 1; done
}

ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "the template, the tool server, ntfy, the policies and the Agent are tracked by $EX_APP" all_tracked
check "kagent's tool server has no rights where the workflows run" kagent_has_no_rights
checks_begin

ex_log "The agent"
check "the agent asks, can't approve, and says that the request waits" agent_asks
check "the request names the agent's own identity (its session's actor)" asked_by_its_session
check "the probe ran with a genuine actor JWT" probe_to allowed "$EX_NAMESPACE" "$AUDIENCE"
agent_checks "$TMP/allowed"
check "its sandbox reaches neither the tool server, nor Argo, nor Kubernetes" nothing_else_reachable "$TMP/allowed"
check "the probe ran as an actor of atespace $PROBE_OTHER_ATESPACE" probe_to other-atespace "$PROBE_OTHER_ATESPACE" "$AUDIENCE"
check "another atespace is refused (403)" refused_everywhere "$TMP/other-atespace" 403
check "the probe ran with audience ex-08-other" probe_to wrong-audience "$EX_NAMESPACE" ex-08-other
check "another audience is refused (401)" refused_everywhere "$TMP/wrong-audience" 401

admission_checks
waiting_checks
decision_checks "$AGENT_REQUEST"
notification_checks "$WAITING" "Waiting $RUN" "Words of an agent"
once_checks "$AGENT_REQUEST" "$AGENT_TITLE" "$AGENT_TEXT"
checks_end

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
