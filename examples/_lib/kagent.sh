# shellcheck shell=bash
# ---------------------------------------------------------------------------
# kagent helpers for agent examples. Acting AS a Keycloak user goes through the
# platform's scripts (they sign the user in through the `kagent` client and
# port-forward the controller):
#
#   ex_kagent_invoke <ns>/<agent> <user> <password> <message>
#                           one A2A SendMessage (scripts/kagent/invoke-agent-as.sh);
#                           prints "[user -> ns/agent] <state>" and the reply
#   ex_kagent_sessions <user> <password> list|delete [<ns>/<agent>]
#                           the user's sessions (scripts/kagent/sessions-as.sh);
#                           list prints "<id> <ns>/<agent> <state>" per session
#   ex_kagent_token <user> <password>
#                           the token kagent gets for this user (aud=kagent, realm
#                           roles in `groups`), for calls that bypass the agent
#   ex_kagent_unauthenticated <path>
#                           HTTP status of a POST to the controller API without
#                           a token (path e.g. /agents/<ns>/<agent> or /mcp)
#
# Sessions are creator-scoped and pin the Agent's Substrate actor template and
# golden tag (platform ADR 0008 decision 4), so teardown deletes the user's
# sessions before the Agent and the user.
#   EX_AGENT_TIMEOUT  seconds to wait for an agent's reply (300)
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_AGENT_TIMEOUT:=300}"

ex_kagent_invoke() {
  local agent="$1" user="$2" password="$3" message="$4"
  AGENT_USER_PASSWORD="$password" AGENT_TIMEOUT="$EX_AGENT_TIMEOUT" \
    "$(ex_platform_script scripts/kagent/invoke-agent-as.sh)" "$agent" "$user" "$message"
}

ex_kagent_sessions() {
  local user="$1" password="$2"; shift 2
  AGENT_USER_PASSWORD="$password" "$(ex_platform_script scripts/kagent/sessions-as.sh)" "$user" "$@"
}

# In a subshell: the platform library sets globals and exits on errors.
ex_kagent_token() (
  script="$(ex_platform_script scripts/kagent/invoke-agent-as.sh)" || exit 1
  # shellcheck disable=SC1091  # in the platform repo
  source "$(dirname "$script")/lib-kagent-user.sh"
  KAGENT_TMP="$(mktemp -d)"; trap 'rm -rf "$KAGENT_TMP"' EXIT
  kagent_user_signin "$1" "$2"
  printf '%s\n' "$KAGENT_TOKEN"
)

ex_kagent_unauthenticated() {
  local path="$1" port pid ready=0 code log
  port="$(( 20000 + RANDOM % 20000 ))"
  log="$(mktemp)"
  kubectl -n kagent-system port-forward svc/kagent-controller "$port:8083" >"$log" 2>&1 & pid=$!
  for _ in $(seq 1 20); do curl -s -o /dev/null "http://127.0.0.1:$port/" && { ready=1; break; }; sleep 0.5; done
  if (( ready )); then
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 30 -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' -H 'A2A-Version: 1.0' "http://127.0.0.1:$port$path" \
      -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}')"
  else
    cat "$log" >&2
  fi
  kill "$pid" 2>/dev/null || true
  rm -f "$log"
  (( ready )) || return 1
  printf '%s\n' "$code"
}
