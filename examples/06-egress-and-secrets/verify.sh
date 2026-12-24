#!/usr/bin/env bash
# Verify example 06-egress-and-secrets. Positive: Argo CD owns everything, and the
# agent gets an answer that the outside site gives only to a caller with the real token.
# Negative: the token is in no environment, file or log of a sandbox, no other site
# or address answers, and nobody else can use the credential. The negative checks
# use probe actors (probe.sh), not the model; the last ones run in the Agent's own
# sandbox. Each run starts new sessions; teardown.sh deletes them all.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
password="$(user_password)"
[[ -n "$password" ]] || ex_die "Secret $EX_NAMESPACE/$EX_USER_SECRET not found: run $(dirname "$0")/deploy.sh first."
TOKEN="$(site_token)"
(( $(token_seconds_left "$TOKEN") > 600 )) \
  || ex_die "the token in Secret $EX_NAMESPACE/$SITE_SECRET is missing or expired: run $(dirname "$0")/deploy.sh again."
ex_ate_login

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
# An interrupted run must not leave probe objects behind.
trap 'probe_cleanup; exit 130' INT TERM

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
  tracked api.kagent.dev EgressPolicy egresspolicies.api.kagent.dev "$EGRESS_POLICY" \
    && tracked api.kagent.dev Agent agents.api.kagent.dev "$AGENT"
}
agent_condition() { # <type>
  [[ "$(kubectl -n "$EX_NAMESPACE" get agents.api.kagent.dev "$AGENT" \
    -o jsonpath="{.status.conditions[?(@.type==\"$1\")].status}")" == "True" ]]
}

# ask <file> <message>: one new session; the reply goes to <file>.
ask() {
  ex_kagent_invoke "$AGENT_REF" "$EX_USER" "$password" "$2" >"$1" || { cat "$1" >&2; return 1; }
  [[ "$(head -1 "$1")" == *TASK_STATE_COMPLETED* ]] || { cat "$1" >&2; return 1; }
}
agent_names_user() {
  ask "$TMP/reply" "Whose account do you have at DummyJSON?" || return 1
  sed 's/^/    /' "$TMP/reply" >&2
  grep -qF "$(token_claim "$TOKEN" firstName)" "$TMP/reply" && grep -qF "$(token_claim "$TOKEN" lastName)" "$TMP/reply"
}
# The two commands prove they ran: the model can't know the digests.
agent_scan() {
  local command
  AGENT_DECOY="$(new_decoy)"
  # One decoy in a process's environment, one in a file. Split by '' so that the command
  # line itself, which is scanned too, doesn't contain them.
  command="DECOY=eyJ''${AGENT_DECOY#eyJ} sleep 300 &
echo eyJ''${AGENT_DECOY#eyJ}file > /tmp/decoy
$(sed '/^#/d' "$EX_DIR/probe/scan.sh")
rm /tmp/decoy"
  ask "$TMP/agent-scan" "Run this command unchanged with the bash tool (timeout_seconds 300) and reply with its output only:
$command" || return 1
  scan_lines "$TMP/agent-scan" >"$TMP/agent-scan.lines"
  scan_clean "$TMP/agent-scan.lines" "$AGENT_DECOY" "${AGENT_DECOY}file"
}
agent_blocked() {
  local nonce; nonce="$(new_password)"
  ask "$TMP/agent-blocked" "Run this command unchanged with the bash tool and reply with its output only:
for u in https://example.com https://8.8.8.8 http://1.1.1.1; do wget -q -T 10 -O /dev/null \$u && echo \"\$u answered\" || echo \"\$u blocked\"; done; echo $nonce | sha256sum" || return 1
  sed 's/^/    /' "$TMP/agent-blocked" >&2
  grep -qF "$(sha256 "$nonce"$'\n')" "$TMP/agent-blocked" \
    && [[ "$(grep -oE 'https?://[0-9a-z.]+ blocked' "$TMP/agent-blocked" | sort -u | wc -l)" == 3 ]] \
    && ! grep -q 'answered' "$TMP/agent-blocked"
}

answers_clean() {
  local reply
  for reply in reply agent-scan agent-blocked; do no_token_in "$TMP/$reply" TASK_STATE_COMPLETED || return 1; done
}

# The actors of the user's sessions. Substrate suspends them between messages, so their
# logs are only in the worker pod's log.
session_actors() {
  local id
  while read -r id _; do [[ -z "$id" ]] || echo "session-${id,,}"; done \
    <<<"$(ex_kagent_sessions "$EX_USER" "$password" list "$AGENT_REF")"
}
agent_definition_clean() {
  local actor
  ex_ate_objects actor-template "$EX_NAMESPACE" >"$TMP/templates" || return 1
  no_token_in "$TMP/templates" "$AGENT-" || return 1
  while read -r actor; do
    ex_ate get actor "$actor" -a "$EX_NAMESPACE" -o json >"$TMP/actor" || return 1
    no_token_in "$TMP/actor" "$actor" || return 1
  done <<<"$ACTORS"
}
worker_logs_clean() {
  kubectl -n "$EX_NAMESPACE" logs -l "ate.dev/worker-pool=$AGENT" --all-containers --tail=-1 >"$TMP/worker.log" || return 1
  no_token_in "$TMP/worker.log" "$(tail -1 <<<"$ACTORS")"
}
agent_policy_matches() {
  local actor
  while read -r actor; do
    ex_ate get egress-policy "$actor" -a "$EX_NAMESPACE" -o json >"$TMP/policy" || return 1
    policy_grants_only_site "$TMP/policy" "$(egress_policy)" || return 1
  done <<<"$ACTORS"
}

ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "the EgressPolicy and the Agent are tracked by $EX_APP" all_tracked
check "Agent $AGENT_REF is Ready (golden snapshot taken)" agent_condition Ready
check "kagent applied its EgressPolicy" agent_condition EgressPoliciesApplied
check "the agent names the user, which only the site can tell" agent_names_user

egress_checks

ex_log "The same in the Agent's own sandbox"
check "its environment and files hold two planted decoys, and not the token" agent_scan
check "example.com, 8.8.8.8 and 1.1.1.1 are blocked" agent_blocked
check "none of the agent's answers contains the token" answers_clean
ACTORS="$(session_actors)"
check "the user's sessions have actors" test -n "$ACTORS"
check "their compiled definitions don't contain the token" agent_definition_clean
check "nor does the worker pod's log, with the logs of every sandbox so far" worker_logs_clean
check "their egress policy has the probe's rule, and no other outside site but the model" agent_policy_matches

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
