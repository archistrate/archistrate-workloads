# shellcheck shell=bash
# ---------------------------------------------------------------------------
# The part of verify.sh that needs only the MCP server, agentgateway and
# Substrate: no Argo CD, Keycloak, kagent or model. Sourced after lib.sh, with
# TMP set to a private directory.
# ---------------------------------------------------------------------------

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

server_pod() {
  kubectl -n "$EX_NAMESPACE" get pods -l "app.kubernetes.io/name=$SERVER" --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}'
}
# One JSON line per tool call that reached the server: .tool .caller .token_received
server_calls() {
  kubectl -n "$EX_NAMESPACE" logs "deployment/$SERVER" --tail=-1 | jq -cR 'fromjson? | select(.message == "tool call")'
}

gateway_accepted() {
  local name json
  for name in "$SERVER-actors" "$SERVER-tools"; do
    json="$(kubectl -n "$EX_NAMESPACE" get agentgatewaypolicies.agentgateway.dev "$name" -o json)" || return 1
    jq -e '[.status.ancestors[]?.conditions[]?] | (length > 0) and all(.status == "True")' >/dev/null <<<"$json" \
      || { jq -c '.status' <<<"$json" >&2; return 1; }
  done
  for name in "$SERVER" substrate-idp; do
    [[ "$(kubectl -n "$EX_NAMESPACE" get agentgatewaybackends.agentgateway.dev "$name" \
      -o jsonpath='{.status.conditions[?(@.type=="Accepted")].status}')" == True ]] || return 1
  done
  json="$(kubectl -n "$EX_NAMESPACE" get httproutes.gateway.networking.k8s.io "$SERVER-actors" -o json)" || return 1
  jq -e '[.status.parents[]?.conditions[]?] | (length > 0) and all(.status == "True")' >/dev/null <<<"$json"
}

# answer <file> <request>: "<status> <answer>" of a probe's request, also shown.
answer() {
  local line
  line="$(sed -n "s/^PROBE $2 //p" "$1")"
  printf '    %s: %s\n' "$2" "${line:-no answer}" | cut -c1-200 >&2
  printf '%s\n' "$line"
}
answers() { # <file> <request> <regex>
  local line; line="$(answer "$1" "$2")"
  grep -qE "$3" <<<"$line"
}
tools_filtered() {
  local line; line="$(answer "$TMP/allowed" tools-list)"
  [[ "${line%% *}" == 200 && "$(jq -c '[.result.tools[].name]' <<<"${line#* }")" == '["list_notes"]' ]]
}
read_allowed() {
  local line; line="$(answer "$TMP/allowed" read)"
  [[ "${line%% *}" == 200 && "$(jq -r '.result.content[0].text' <<<"${line#* }")" == *"$(server_pod)"* ]]
}
refused_everywhere() { # <file> <status>
  local request
  for request in initialize tools-list read write; do answers "$1" "$request" "^$2 " || return 1; done
}
# Over the pod's whole life, so also from earlier runs. The read proves the log works.
write_never_arrived() {
  local calls; calls="$(server_calls)"
  grep -q '"tool":"list_notes"' <<<"$calls" && ! grep -q '"tool":"add_note"' <<<"$calls"
}
token_stays_at_gateway() {
  jq -se 'length > 0 and all(.token_received == false)' >/dev/null <<<"$(server_calls)"
}

gateway_checks() {
  ex_log "An actor of atespace $EX_NAMESPACE that ignores the Agent's tool list"
  check "the probe ran with a genuine actor JWT" probe_to allowed "$EX_NAMESPACE" "$AUDIENCE"
  check "it may read: list_notes returns the notebook" read_allowed
  check "layer 4: tools/list shows it list_notes only" tools_filtered
  check "layer 4: add_note is refused by the gateway (400, -32602)" answers "$TMP/allowed" write '^400 .*"code":-32602'
  check "layer 4: no add_note call has ever reached the server" write_never_arrived
  check "layer 2: the server itself is out of the sandbox's reach" answers "$TMP/allowed" direct '^000 .*Could not resolve host'
  check "the token stays at the gateway; the server gets only the subject" token_stays_at_gateway

  ex_log "Genuine actor JWTs the route must refuse"
  check "the probe ran as an actor of atespace $PROBE_OTHER_ATESPACE" probe_to other-atespace "$PROBE_OTHER_ATESPACE" "$AUDIENCE"
  check "layer 3: another atespace is refused (403)" refused_everywhere "$TMP/other-atespace" 403
  check "the probe ran with audience ex-02-other" probe_to wrong-audience "$EX_NAMESPACE" ex-02-other
  check "layer 3: another audience is refused (401)" refused_everywhere "$TMP/wrong-audience" 401

  ex_log "An ordinary pod in $EX_NAMESPACE"
  check "the probe pod ran" pod_to
  check "layer 3: no token is refused (401)" answers "$TMP/pod" gateway '^401 '
  check "NetworkPolicy: a direct call to the server times out" answers "$TMP/pod" server '^000 curl exit 28$'
}
probe_to() { probe_actor "$1" "$2" "$3" >"$TMP/$1"; }
pod_to() { probe_pod >"$TMP/pod"; }
