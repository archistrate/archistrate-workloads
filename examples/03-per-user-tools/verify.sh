#!/usr/bin/env bash
# Verify example 03-per-user-tools: two users ask the same Agent the same question.
# alice gets an answer from the notebook, bob gets a 403 at the gateway. Then the
# same rules are checked without the model, by calling the gateway with each user's
# own token, and alice's tools are shown to follow her groups. Each run starts one
# session per user; teardown.sh deletes them all.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
for user in "${USERS[@]}"; do
  [[ -n "$(user_password "$user")" ]] \
    || ex_die "no password for $user in Secret $EX_NAMESPACE/$USERS_SECRET: run $(dirname "$0")/deploy.sh first."
done
ex_kc_login

TMP="$(mktemp -d)"
# shellcheck source=checks.sh
source "$EX_DIR/checks.sh"
ALICE_IS_WRITER=0
cleanup() {
  [[ -z "$GATEWAY_PF" ]] || kill "$GATEWAY_PF" 2>/dev/null || true
  (( ALICE_IS_WRITER == 0 )) || ex_kc_user_leave "$(username alice)" "$WRITERS" || true
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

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
  tracked apps Deployment deployments.apps "$SERVER" \
    && tracked networking.k8s.io NetworkPolicy networkpolicies.networking.k8s.io "$SERVER" \
    && tracked gateway.networking.k8s.io HTTPRoute httproutes.gateway.networking.k8s.io "$SERVER" \
    && tracked agentgateway.dev AgentgatewayPolicy agentgatewaypolicies.agentgateway.dev "$SERVER-access" \
    && tracked agentgateway.dev AgentgatewayPolicy agentgatewaypolicies.agentgateway.dev "$SERVER-tools" \
    && tracked api.kagent.dev RemoteMCPServer remotemcpservers.api.kagent.dev "$SERVER" \
    && tracked api.kagent.dev Agent agents.api.kagent.dev "$AGENT"
}
agent_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get agents.api.kagent.dev "$AGENT" \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" == "True" ]]
}

roles_differ() {
  claims alice | jq -c '{preferred_username, aud, groups}' | sed 's/^/    /' >&2
  claims bob | jq -c '{preferred_username, aud, groups}' | sed 's/^/    /' >&2
  claims alice | jq -e --arg r "$READER_ROLE" --arg w "$WRITER_ROLE" '.groups | index("kagent-user") and index($r) and (index($w) | not)' >/dev/null \
    && claims bob | jq -e --arg r "$READER_ROLE" --arg w "$WRITER_ROLE" '.groups | index("kagent-user") and (index($r) or index($w) | not)' >/dev/null
}

QUESTION="Which user do your tools say I am, and which pod does the notebook live in? Quote both exactly."
# ask <alice|bob>: the reply is in $TMP/<user>.reply; fails if the Agent reports an error.
ask() {
  local rc=0
  ex_kagent_invoke "$AGENT_REF" "$(username "$1")" "$(user_password "$1")" "$QUESTION" >"$TMP/$1.reply" || rc=$?
  sed 's/^/    /' "$TMP/$1.reply" >&2
  return "$rc"
}
alice_answered() {
  local answer
  ask alice && [[ "$(head -1 "$TMP/alice.reply")" == *TASK_STATE_COMPLETED* ]] || return 1
  answer="$(tail -n +2 "$TMP/alice.reply")"
  [[ "$answer" == *"$(server_pod)"* && "$answer" == *"$(username alice)"* ]]
}
# By position in the log, not by time: the cluster's clock can differ from this machine's.
server_saw_alice() {
  server_calls | jq -se --argjson n "$SERVER_BEFORE" --arg sub "$ALICE" \
    '.[$n:] | (map(select(.caller == $sub).tool) | index("list_notes")) and all(.caller == $sub)' >/dev/null
}
# However the Agent words it (or fails), the notebook's content must not be there.
bob_learned_nothing() {
  ask bob || true
  [[ -s "$TMP/bob.reply" ]] && ! grep -qF "$(server_pod)" "$TMP/bob.reply"
}
gateway_refused_bob() {
  local statuses
  statuses="$(gateway_calls "$BOB" | tail -n +"$((BOB_BEFORE + 1))" | sed -nE 's/.*http\.status=([0-9]+).*/\1/p' | sort | uniq -c)"
  printf '    status of the calls with bob as jwt.sub: %s\n' "${statuses:-no calls}" >&2
  [[ "$statuses" =~ ^\ *[0-9]+\ 403$ ]]
}
never_reached_server() { # <sub>
  local calls; calls="$(server_calls)"
  grep -qF "\"caller\":\"$ALICE\"" <<<"$calls" && ! grep -qF "$1" <<<"$calls"
}
token_stays_at_gateway() {
  jq -se 'length > 0 and all(.token_received == false)' >/dev/null <<<"$(server_calls)"
}
refused_everywhere() { # <who> <status>
  local request
  answers "^$2 " "$1" tools/list '{}' || return 1
  for request in whoami list_notes add_note; do
    answers "^$2 " "$1" tools/call "{\"name\":\"$request\",\"arguments\":{\"text\":\"x\"}}" || return 1
  done
}
issued_for_kagent() { [[ "$(claims alice | jq -r '[.aud] | flatten | join(" ")')" == kagent ]]; }

ex_log "Setup"
# An interrupted run may have left alice a writer.
ex_kc_user_leave "$(username alice)" "$WRITERS"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "the server, its route, policies and the Agent are tracked by $EX_APP" all_tracked
check "agentgateway accepted the route, the backend and both policies" gateway_accepted
check "Agent $AGENT_REF is Ready (golden snapshot taken)" agent_ready
sign_in alice alice
sign_in bob bob
ALICE="$(claims alice | jq -r .sub)" BOB="$(claims bob | jq -r .sub)"
check "both users may use kagent; only alice's token has a notebook role" roles_differ

ex_log "Two users, one Agent, the same question"
SERVER_BEFORE="$(server_calls | wc -l)"
check "alice gets an answer only the notebook and her identity can give" alice_answered
check "the server saw alice herself, not the agent or a shared account" server_saw_alice
BOB_BEFORE="$(gateway_calls "$BOB" | wc -l)"
check "bob's answer has nothing from the notebook" bob_learned_nothing
check "the agent called the gateway as bob, and got only 403" gateway_refused_bob

ex_log "The same users without the Agent: their own tokens at the gateway"
# Fresh tokens: they live 5 minutes, and two turns of a real model can take longer.
sign_in alice alice
sign_in bob bob
gateway_open
check "alice sees the tools of a reader" tools_are alice '["list_notes","whoami"]'
check "she reads the notebook" tool_says "$(server_pod)" alice tools/call '{"name":"list_notes","arguments":{}}'
check "she can't pose as someone else: the gateway overwrites the user headers" \
  tool_says "You are $(username alice) (subject $ALICE)." alice tools/call '{"name":"whoami","arguments":{}}' "x-caller-sub: $BOB" "x-caller-name: $(username bob)"
check "she can't write: add_note is refused by the gateway (400, -32602)" answers '^400 .*"code":-32602' alice tools/call "$ADD_NOTE"
check "bob is refused everything (403)" refused_everywhere bob 403
check "no call of bob's has ever reached the server" never_reached_server "$BOB"
check "without a token everything is refused (401)" refused_everywhere nobody 401
check "NetworkPolicy: a pod in $EX_NAMESPACE can't go around the gateway" pod_blocked

ex_log "Access follows the user's groups"
ALICE_IS_WRITER=1
ex_kc_user_join "$(username alice)" "$WRITERS"
sign_in alice-writer alice
check "alice, now a writer, sees add_note too" tools_are alice-writer '["add_note","list_notes","whoami"]'
check "and her note carries her name" tool_says "by $(username alice)." alice-writer tools/call "$ADD_NOTE"
ex_kc_user_leave "$(username alice)" "$WRITERS"
ALICE_IS_WRITER=0
sign_in alice-again alice
check "out of the group, her next token can't write any more" answers '^400 .*"code":-32602' alice-again tools/call "$ADD_NOTE"

ex_log "Passthrough, not OAuth OBO"
check "the gateway accepted a token that was issued for kagent (aud=kagent)" issued_for_kagent
check "the token stays at the gateway; the server gets only the user" token_stays_at_gateway

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
