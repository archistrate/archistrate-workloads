# shellcheck shell=bash
# shellcheck disable=SC2034  # read by verify.sh
# ---------------------------------------------------------------------------
# Requests and checks for verify.sh. Sourced after lib.sh, with TMP set to a private
# directory. A request goes out as one of these callers; each has its token (or none)
# in $TMP/<caller>.auth:
#
#   alice    in the edge's group, through the edge's own client
#   bob      the same client; may use kagent, but isn't in the group
#   kagent   alice again, same roles, but her token was issued for the kagent UI
#   forged   alice's claims with a signature that isn't Keycloak's
#   nobody   no token
#
#   sign_in                 get all the tokens (they live 5 minutes)
#   claims <caller>         the token's claims, as JSON
#   request <caller> <url> <body> [header...]
#                           POST: "<HTTP status> <answer>" on one line, also shown
#   server_calls            one JSON line per tool call that reached edge-mcp
#   agentgateway_open       port-forward agentgateway; sets INSIDE_URL, the Agent's
#                           endpoint there, and GATEWAY_PF
# ---------------------------------------------------------------------------

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

# Tokens stay in files of the private directory, not on a command line.
_keep() { printf 'Authorization: Bearer %s\n' "$2" >"$TMP/$1.auth"; }

sign_in() {
  local user token signature
  for user in alice bob; do
    token="$(ex_oidc_device_token "$CLIENT" ex_oidc_device_approve "$(username "$user")" "$(user_password "$user")")" || return 1
    _keep "$user" "$token"
  done
  token="$(ex_kagent_token "$(username alice)" "$(user_password alice)")" || return 1
  _keep kagent "$token"
  # Reversed, a signature has the right length and alphabet, and is wrong.
  token="$(sed 's/^Authorization: Bearer //' "$TMP/alice.auth")"
  signature="$(rev <<<"${token##*.}")"
  _keep forged "${token%.*}.$signature"
}

claims() {
  local payload
  payload="$(cut -d. -f2 "$TMP/$1.auth" | tr '_-' '/+')"
  while (( ${#payload} % 4 )); do payload+="="; done
  base64 -d <<<"$payload"
}

request() {
  local caller="$1" url="$2" body="$3" header args=() line; shift 3
  [[ ! -f "$TMP/$caller.auth" ]] || args+=(-H "@$TMP/$caller.auth")
  for header in "$@"; do args+=(-H "$header"); done
  : >"$TMP/body"
  line="$(_ex_oidc_curl --max-time "$EX_AGENT_TIMEOUT" -o "$TMP/body" -w '%{http_code}' "$url" "${args[@]}" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-06-18' -H 'A2A-Version: 1.0' -d "$body" || true) $(tr -d '\r\n' <"$TMP/body")"
  printf '    %s %s: %s\n' "$caller" "$(sed -E 's#^https?://##; s#[?].*#?...#' <<<"$url")" "$line" | cut -c1-240 >&2
  printf '%s\n' "$line"
}

LIST_TOOLS='{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'
tool_call() { jq -cn --arg n "$1" '{jsonrpc: "2.0", id: 1, method: "tools/call", params: {name: $n, arguments: {}}}'; }
message() {
  jq -cn --arg t "$1" --arg m "$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')" \
    '{jsonrpc: "2.0", id: 1, method: "SendMessage", params: {message: {messageId: $m, role: "ROLE_USER", parts: [{text: $t}]}}}'
}

answers() { # <regex> <request arguments...>
  local regex="$1" line; shift
  line="$(request "$@")"
  grep -qE "$regex" <<<"$line"
}
# refused <regex> <caller>: both endpoints give this answer.
refused() {
  answers "$1" "$2" "$MCP_URL" "$LIST_TOOLS" && answers "$1" "$2" "$AGENT_URL" "$(message hello)"
}
tools_are() { # <caller> <JSON array, sorted>
  local line; line="$(request "$1" "$MCP_URL" "$LIST_TOOLS")"
  [[ "${line%% *}" == 200 && "$(jq -c '[.result.tools[].name] | sort' <<<"${line#* }")" == "$2" ]]
}
tool_says() { # <text> <caller> <tool> [header...]
  local text="$1" caller="$2" tool="$3" line; shift 3
  line="$(request "$caller" "$MCP_URL" "$(tool_call "$tool")" "$@")"
  [[ "${line%% *}" == 200 && "$(jq -r '.result.content[0].text' <<<"${line#* }")" == *"$text"* ]]
}
agent_says() { # <text> <caller> <question>
  local line answer
  line="$(request "$2" "$AGENT_URL" "$(message "$3")")"
  [[ "${line%% *}" == 200 ]] || return 1
  answer="$(jq -r '.result.task | .status.state, (.artifacts[]?.parts[]?.text // empty)' <<<"${line#* }")"
  [[ "$answer" == TASK_STATE_COMPLETED* && "$answer" == *"$1"* ]]
}

server_pod() {
  kubectl -n "$EX_NAMESPACE" get pods -l "app.kubernetes.io/name=$SERVER" --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}'
}
server_calls() {
  kubectl -n "$EX_NAMESPACE" logs "deployment/$SERVER" --tail=-1 | jq -cR 'fromjson? | select(.message == "tool call")'
}

INSIDE_URL="" GATEWAY_PF=""
agentgateway_open() {
  local port; port="$(( 20000 + RANDOM % 20000 ))"
  kubectl -n agentgateway port-forward svc/agentgateway "$port:8080" >"$TMP/pf.log" 2>&1 & GATEWAY_PF=$!
  INSIDE_URL="http://127.0.0.1:$port/agents/$AGENT_REF"
  for _ in $(seq 1 20); do curl -s -o /dev/null "http://127.0.0.1:$port/" && return 0; sleep 0.5; done
  cat "$TMP/pf.log" >&2
  ex_die "the port-forward to agentgateway did not come up."
}

# all_true <namespace> <resource> <name>: every condition its controllers report is True.
all_true() {
  local json
  json="$(kubectl -n "$1" get "$2" "$3" -o json)" || return 1
  jq -e '[(.status.conditions, .status.parents[]?.conditions, .status.ancestors[]?.conditions) | arrays | .[]]
         | length > 0 and all(.status == "True")' >/dev/null <<<"$json" \
    || { echo "    $2 $1/$3: $(jq -c '.status' <<<"$json")" >&2; return 1; }
}

# private_only <DNS-JSON answer>: no address in it, or only private ones.
private_only() {
  jq -e '(.Status == 0 or .Status == 3) and
         ([.Answer[]? | select(.type == 1 or .type == 28).data]
          | all(test("^(10\\.|192\\.168\\.|172\\.(1[6-9]|2[0-9]|3[01])\\.|127\\.|f[cd][0-9a-f]{2}:)")))' >/dev/null
}

# A pod in the namespace calls what is behind the edge, with the headers and the token
# (alice's claims, unsigned) that each would believe: "PROBE <target> <status> curl exit <code>".
PROBE_POD="probe-pod"
pod_blocked() {
  local lines unsigned
  unsigned="$(printf '{"alg":"none"}' | base64 | tr -d '=\n').$(claims alice | base64 -w0 | tr '/+' '_-' | tr -d '=')."
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  # shellcheck disable=SC2016  # expanded in the pod
  jq -n --arg name "$PROBE_POD" --arg image "$CURL_IMAGE" --arg key "$EX_NAME_LABEL" --arg ex "$EX_NAME" \
    --arg server "$SERVER_URL" --arg controller "$CONTROLLER_URL" --arg token "$unsigned" --arg body "$LIST_TOOLS" --arg script '
      for target in "server $SERVER_URL" "controller $CONTROLLER_URL"; do
        status="$(curl -s -m 10 -o /dev/null -w "%{http_code}" "${target#* }" -H "Content-Type: application/json" \
          -H "Accept: application/json, text/event-stream" -H "Authorization: Bearer $TOKEN" \
          -H "x-caller-sub: forged" -H "x-caller-name: forged" -d "$BODY")"
        echo "PROBE ${target%% *} $status curl exit $?"
      done' '{
      apiVersion: "v1", kind: "Pod", metadata: {$name, labels: {($key): $ex}},
      spec: {restartPolicy: "Never", automountServiceAccountToken: false,
             securityContext: {runAsNonRoot: true, runAsUser: 100, seccompProfile: {type: "RuntimeDefault"}},
             containers: [{name: "probe", $image, command: ["sh", "-c", $script],
                           env: [{name: "SERVER_URL", value: $server}, {name: "CONTROLLER_URL", value: $controller},
                                 {name: "TOKEN", value: $token}, {name: "BODY", value: $body}],
                           securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}}]}
    }' | kubectl -n "$EX_NAMESPACE" apply -f - >/dev/null
  kubectl -n "$EX_NAMESPACE" wait pod "$PROBE_POD" --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null || true
  lines="$(kubectl -n "$EX_NAMESPACE" logs "$PROBE_POD" || true)"
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  printf '    %s\n' "${lines//$'\n'/$'\n    '}" >&2
  [[ "$lines" == $'PROBE server 000 curl exit 28\nPROBE controller 000 curl exit 28' ]]
}
