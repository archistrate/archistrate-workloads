# shellcheck shell=bash
# shellcheck disable=SC2034  # read by verify.sh
# ---------------------------------------------------------------------------
# Requests for verify.sh that go around the Agent, as a user (or nobody) would
# send them with a token of their own. The model proves nothing about enforcement:
# it doesn't call a tool it isn't offered. Sourced after lib.sh, with TMP set to
# a private directory.
#
#   gateway_open                  port-forward agentgateway; sets GATEWAY and GATEWAY_PF
#   sign_in <who> <user>          get a token for user alice|bob; requests as <who> use it
#   claims <who>                  the token's claims, as JSON
#   mcp <who> <method> <params> [header...]
#                                 one MCP request: "<HTTP status> <answer>", also shown.
#                                 <who> `nobody` has no token
#   server_calls                  one JSON line per tool call that reached the server, over
#                                 the pod's whole life (so also from earlier runs)
#   gateway_calls <sub>           agentgateway's log lines of this route for a user
# ---------------------------------------------------------------------------

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

GATEWAY="" GATEWAY_PF=""
gateway_open() {
  local port; port="$(( 20000 + RANDOM % 20000 ))"
  kubectl -n agentgateway port-forward svc/agentgateway "$port:8080" >"$TMP/pf.log" 2>&1 & GATEWAY_PF=$!
  GATEWAY="http://127.0.0.1:$port$GATEWAY_PATH"
  for _ in $(seq 1 20); do curl -s -o /dev/null "http://127.0.0.1:$port/" && return 0; sleep 0.5; done
  cat "$TMP/pf.log" >&2
  ex_die "the port-forward to agentgateway did not come up."
}

# Tokens stay in files of the private directory, not on a command line.
sign_in() {
  local token
  token="$(ex_kagent_token "$(username "$2")" "$(user_password "$2")")" || return 1
  printf 'Authorization: Bearer %s\n' "$token" >"$TMP/$1.auth"
  rm -f "$TMP/$1.session"
}

claims() {
  local payload
  payload="$(cut -d. -f2 "$TMP/$1.auth" | tr '_-' '/+')"
  while (( ${#payload} % 4 )); do payload+="="; done
  base64 -d <<<"$payload"
}

_post() { # <who> <method> <params> [header...]
  local who="$1" body header args=()
  body="$(jq -cn --arg m "$2" --argjson p "$3" '{jsonrpc: "2.0", id: 1, method: $m, params: $p}')"
  shift 3
  [[ ! -f "$TMP/$who.auth" ]] || args+=(-H "@$TMP/$who.auth")
  [[ ! -s "$TMP/$who.session" ]] || args+=(-H "@$TMP/$who.session")
  for header in "$@"; do args+=(-H "$header"); done
  curl -sS -m 30 -D "$TMP/head" -o "$TMP/body" -w '%{http_code}' "$GATEWAY" "${args[@]}" \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-06-18' -d "$body" || true
  printf ' %s\n' "$(sed -e '/^event:/d' -e 's/^data: //' "$TMP/body" | tr -d '\r\n')"
}

mcp() {
  local line
  # agentgateway keeps a session per client. A refused user never gets one.
  if [[ ! -f "$TMP/$1.session" ]]; then
    _post "$1" initialize '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"verify","version":"1"}}' >/dev/null
    grep -i '^mcp-session-id:' "$TMP/head" | tr -d '\r' >"$TMP/$1.session" || true
  fi
  line="$(_post "$@")"
  printf '    %s %s: %s\n' "$1" "$2$(jq -r 'if .name then " \(.name)" else "" end' <<<"$3")" "$line" | cut -c1-220 >&2
  printf '%s\n' "$line"
}

server_pod() {
  kubectl -n "$EX_NAMESPACE" get pods -l "app.kubernetes.io/name=$SERVER" --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}'
}
server_calls() {
  kubectl -n "$EX_NAMESPACE" logs "deployment/$SERVER" --tail=-1 | jq -cR 'fromjson? | select(.message == "tool call")'
}
gateway_calls() {
  kubectl -n agentgateway logs -l gateway.networking.k8s.io/gateway-name=agentgateway --tail=-1 \
    | grep -F "http.path=$GATEWAY_PATH" | grep -F "jwt.sub=$1" || true
}

gateway_accepted() {
  local name json
  for name in "$SERVER-access" "$SERVER-tools"; do
    json="$(kubectl -n "$EX_NAMESPACE" get agentgatewaypolicies.agentgateway.dev "$name" -o json)" || return 1
    jq -e '[.status.ancestors[]?.conditions[]?] | (length > 0) and all(.status == "True")' >/dev/null <<<"$json" \
      || { jq -c '.status' <<<"$json" >&2; return 1; }
  done
  [[ "$(kubectl -n "$EX_NAMESPACE" get agentgatewaybackends.agentgateway.dev "$SERVER" \
    -o jsonpath='{.status.conditions[?(@.type=="Accepted")].status}')" == True ]] || return 1
  json="$(kubectl -n "$EX_NAMESPACE" get httproutes.gateway.networking.k8s.io "$SERVER" -o json)" || return 1
  jq -e '[.status.parents[]?.conditions[]?] | (length > 0) and all(.status == "True")' >/dev/null <<<"$json"
}

answers() { # <regex> <mcp arguments...>
  local regex="$1" line; shift
  line="$(mcp "$@")"
  grep -qE "$regex" <<<"$line"
}
tools_are() { # <who> <JSON array, sorted>
  local line; line="$(mcp "$1" tools/list '{}')"
  [[ "${line%% *}" == 200 && "$(jq -c '[.result.tools[].name] | sort' <<<"${line#* }")" == "$2" ]]
}
tool_says() { # <text> <mcp arguments...>
  local text="$1" line; shift
  line="$(mcp "$@")"
  [[ "${line%% *}" == 200 && "$(jq -r '.result.content[0].text' <<<"${line#* }")" == *"$text"* ]]
}
ADD_NOTE='{"name":"add_note","arguments":{"text":"written by verify.sh"}}'

# A plain pod in the namespace: "PROBE server <status> curl exit <code>".
pod_blocked() {
  local pod=probe-pod line
  kubectl -n "$EX_NAMESPACE" delete pod "$pod" --ignore-not-found --wait=true >/dev/null
  # shellcheck disable=SC2016  # expanded in the pod
  jq -n --arg name "$pod" --arg image "$CURL_IMAGE" --arg key "$EX_NAME_LABEL" --arg ex "$EX_NAME" \
    --arg server "$SERVER_URL" --arg script '
      status="$(curl -s -m 10 -o /dev/null -w "%{http_code}" "$SERVER_URL" -H "Content-Type: application/json" \
        -H "Accept: application/json, text/event-stream" -H "x-caller-sub: forged" -H "x-caller-name: forged" \
        -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}")"
      echo "PROBE server $status curl exit $?"' '{
      apiVersion: "v1", kind: "Pod", metadata: {$name, labels: {($key): $ex}},
      spec: {restartPolicy: "Never", automountServiceAccountToken: false,
             securityContext: {runAsNonRoot: true, runAsUser: 100, seccompProfile: {type: "RuntimeDefault"}},
             containers: [{name: "probe", $image, command: ["sh", "-c", $script], env: [{name: "SERVER_URL", value: $server}],
                           securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}}]}
    }' | kubectl -n "$EX_NAMESPACE" apply -f - >/dev/null
  kubectl -n "$EX_NAMESPACE" wait pod "$pod" --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null || true
  line="$(kubectl -n "$EX_NAMESPACE" logs "$pod" || true)"
  kubectl -n "$EX_NAMESPACE" delete pod "$pod" --ignore-not-found --wait=true >/dev/null
  printf '    %s\n' "$line" >&2
  [[ "$line" == "PROBE server 000 curl exit 28" ]]
}
