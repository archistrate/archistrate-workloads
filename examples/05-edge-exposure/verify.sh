#!/usr/bin/env bash
# Verify example 05-edge-exposure as clients outside the cluster: alice reaches the MCP
# server and the Agent through the edge gateway with a device-flow token. Everyone else
# is refused there, for the right reason, and nothing gets around the gateway. Each run
# starts one session as alice; teardown.sh deletes them all.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
for user in "${USERS[@]}"; do
  [[ -n "$(user_password "$user")" ]] \
    || ex_die "no password for $user in Secret $EX_NAMESPACE/$USERS_SECRET: run $(dirname "$0")/deploy.sh first."
done
# The same gateway serves Keycloak, so both names must lead to the same address.
edge_ip="$(_ex_oidc_curl -o /dev/null -w '%{remote_ip}' "https://$EDGE_HOST/" || true)"
iam_ip="$(_ex_oidc_curl -o /dev/null -w '%{remote_ip}' "$EX_OIDC_ISSUER" || true)"
[[ -n "$edge_ip" && "$edge_ip" == "$iam_ip" ]] \
  || ex_die "$EDGE_HOST leads to '${edge_ip:-nothing}', Keycloak to '${iam_ip:-nothing}'. Update the hosts block (platform kind/scripts/use-cluster.sh)."

TMP="$(mktemp -d)"
# shellcheck source=checks.sh
source "$EX_DIR/checks.sh"
cleanup() {
  [[ -z "$GATEWAY_PF" ]] || kill "$GATEWAY_PF" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
edge_accepted() {
  local name
  for name in edge-mcp edge-agent; do
    all_true "$EX_NAMESPACE" httproutes.gateway.networking.k8s.io "$name" \
      && all_true "$EX_NAMESPACE" trafficpolicies.gateway.kgateway.dev "$name" || return 1
  done
  all_true kagent-system httproutes.gateway.networking.k8s.io "edge-agent-$EX_APP" \
    && all_true kagent-system agentgatewaypolicies.agentgateway.dev "edge-agent-$EX_APP"
}
tokens_differ() {
  local caller
  for caller in alice bob kagent; do
    printf '    %s: %s\n' "$caller" "$(claims "$caller" | jq -c '{preferred_username, azp, aud, groups}')" >&2
  done
  claims alice | jq -e --arg a "$AUDIENCE" --arg r "$ROLE" '.aud == $a and (.groups | index($r))' >/dev/null \
    && claims bob | jq -e --arg a "$AUDIENCE" --arg r "$ROLE" '.aud == $a and (.groups | index("kagent-user") and (index($r) | not))' >/dev/null \
    && claims kagent | jq -e --arg r "$ROLE" '.aud == "kagent" and (.groups | index($r))' >/dev/null
}
sessions() { ex_kagent_sessions "$(username "$1")" "$(user_password "$1")" list "$AGENT_REF" | wc -l; }
one_more_session() { [[ "$(sessions alice)" == "$((ALICE_BEFORE + 1))" ]]; }
no_other_session() { one_more_session && [[ "$(sessions bob)" == "$BOB_BEFORE" ]]; }
# By position in the log, not by time: the cluster's clock can differ from this machine's.
only_alice_reached_the_server() {
  server_calls | jq -se --argjson n "$CALLS_BEFORE" --arg sub "$ALICE" \
    '.[$n:] | length > 0 and all(.caller == $sub and .token_received == false)' >/dev/null
}
only_these_paths() {
  answers '^404 ' alice "https://$EDGE_HOST/agents/ex-01-hello-agent/hello-agent" "$(message hello)" \
    && answers '^404 ' alice "https://$EDGE_HOST/agents/$AGENT_REF/.well-known/agent-card.json" '{}' \
    && answers '^404 ' alice "https://$EDGE_HOST/api/agents" '{}' \
    && answers '^404 ' alice "https://$EDGE_HOST/mcp/agentregistry" "$LIST_TOOLS"
}
# Plain HTTP, where the Cloudflare tunnel enters the gateway. Without a token: it would be readable.
no_plain_http() {
  answers '^404 ' nobody "http://$EDGE_HOST/mcp" "$LIST_TOOLS" \
    && answers '^404 ' nobody "http://$EDGE_HOST/agents/$AGENT_REF" "$(message hello)"
}
# A tunnel hostname resolves to Cloudflare's own addresses.
not_public() {
  local type answer
  for type in A AAAA; do
    answer="$(curl -sS --max-time 15 -H 'Accept: application/dns-json' \
      "https://cloudflare-dns.com/dns-query?name=$EDGE_HOST&type=$type")" || return 1
    printf '    public DNS, %s: %s\n' "$type" "$(jq -c '[.Answer[]?.data]' <<<"$answer")" >&2
    private_only <<<"$answer" || return 1
  done
}

ex_log "Setup"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "both gateways accepted every route and policy" edge_accepted
sign_in || ex_die "sign-in failed."
ALICE="$(claims alice | jq -r .sub)"
check "the tokens differ in one thing each: bob has no edge role, the kagent token another audience" tokens_differ
CALLS_BEFORE="$(server_calls | wc -l)"
ALICE_BEFORE="$(sessions alice)" BOB_BEFORE="$(sessions bob)"

ex_log "alice, from outside, through the edge gateway"
check "she sees the MCP server's tools" tools_are alice '["read_notice","whoami"]'
check "she reads what only the server knows" tool_says "$(server_pod)" alice read_notice
check "she can't pose as someone else: the gateway overwrites the user headers" \
  tool_says "You are $(username alice) (subject $ALICE)." alice whoami "x-caller-sub: forged" "x-caller-name: forged"
check "she gets an answer from the Agent" agent_says "lantern-harbor-42" alice "What is your code phrase?"
check "the conversation belongs to her, not to a shared account" one_more_session

ex_log "Refused at the edge, on both endpoints"
# Fresh tokens: a turn of a real model can take minutes, and an expired token is refused
# for another reason.
sign_in || ex_die "sign-in failed."
check "no token (401)" refused '^401 .*Jwt is missing' nobody
check "a forged token (401)" refused '^401 .*Jwt verification fails' forged
check "alice's token for another audience (403)" refused '^403 .*Audiences in Jwt are not allowed' kagent
check "bob, who may use kagent but has no edge role (403)" refused '^403 .*RBAC: access denied' bob
# A forged one, to keep a real token out of the process list. If the gateway read it, the
# answer would be "Jwt verification fails".
check "a token in the URL isn't even read (401)" answers '^401 .*Jwt is missing' nobody \
  "$MCP_URL?access_token=$(sed 's/^Authorization: Bearer //' "$TMP/forged.auth")" "$LIST_TOOLS"
check "every other path, even for alice (404)" only_these_paths

ex_log "No way around the edge gateway"
check "a pod can't reach the MCP server or kagent's controller directly" pod_blocked
agentgateway_open
check "agentgateway asks for a token itself (401)" answers '^401 ' nobody "$INSIDE_URL" "$(message hello)"
check "and for the audience (401)" answers '^401 ' kagent "$INSIDE_URL" "$(message hello)"
check "and for the role (403)" answers '^403 ' bob "$INSIDE_URL" "$(message hello)"
check "only alice's calls reached the server, without her token" only_alice_reached_the_server
check "none of the refused calls started a conversation" no_other_session

ex_log "Not on the Internet"
check "no plain-HTTP route, the only listener the Cloudflare tunnel uses (404)" no_plain_http
check "public DNS has no public address for $EDGE_HOST" not_public

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
