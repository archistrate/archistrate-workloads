# shellcheck shell=bash
# ---------------------------------------------------------------------------
# The checks of verify.sh. Sourced after lib.sh, with TMP set to a private
# directory and password to the throwaway user's.
# ---------------------------------------------------------------------------

: "${password:?set by verify.sh}"
failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

# --- a person who may read the registry, not publish: a browser session through
# the edge (oauth2-proxy, then agentgateway), as the throwaway user.
reader_signs_in() { [[ "$(ex_oidc_browser "$EX_REGISTRY_URL" "$EX_USER" "$password" "$TMP/jar")" == 200 ]]; }

# The registry may add defaults (uid, tag, timestamps); what was written must be there.
entries_published() {
  local kind name status
  while read -r kind name; do
    status="$(ex_oidc_get "$EX_REGISTRY_URL$(ex_registry_path "$kind" "$name")" "$TMP/jar" "$TMP/entry")"
    printf '    %s %s: %s\n' "$kind" "$name" "$status" >&2
    [[ "$status" == 200 ]] || return 1
    N="$name" K="$kind" yq -N -o=json 'select(.kind == env(K) and .metadata.name == env(N))' "$ENTRIES" >"$TMP/written"
    jq -e --slurpfile written "$TMP/written" 'contains($written[0])' "$TMP/entry" >/dev/null || return 1
  done < <(ex_registry_entries "$ENTRIES")
}

# dryRun: if this were ever allowed, the check would fail but the catalog wouldn't change.
reader_refused() { # <method>
  local status
  status="$(_ex_oidc_curl -b "$TMP/jar" -o "$TMP/refused" -w '%{http_code}' -X "$1" -H 'Content-Type: application/yaml' \
    --data-binary "@$ENTRIES" "$EX_REGISTRY_URL/v0/apply?dryRun=true")" || return 1
  printf '    %s /v0/apply: %s %s\n' "$1" "$status" "$(head -c 150 "$TMP/refused")" >&2
  [[ "$status" == 403 ]]
}

# --- the discovering agent
agent_ready() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get agents.api.kagent.dev "$AGENT" \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" == "True" ]]
}
sessions() { ex_kagent_sessions "$EX_USER" "$password" list "$AGENT_REF" | awk '{print tolower($1)}' | sort; }
agent_discovers() {
  local fact
  ex_kagent_invoke "$AGENT_REF" "$EX_USER" "$password" \
    "Which registered agent can answer questions about a small notebook, and which MCP server does it use? Give both registered names and the server's URL." \
    >"$TMP/reply" || { cat "$TMP/reply" >&2; return 1; }
  sed 's/^/    /' "$TMP/reply" >&2
  [[ "$(head -1 "$TMP/reply")" == *TASK_STATE_COMPLETED* ]] || return 1
  # Neither the question nor the agent's definition holds any of these (tests/entries_test.sh).
  while read -r fact; do
    grep -qF "$fact" "$TMP/reply" || { echo "    missing from the answer: $fact" >&2; return 1; }
  done < <(yq -N -r '.metadata.name, .spec.remote.url // .metadata.name' "$ENTRIES")
}
# agentgateway logs the verified subject and the tool of every MCP call.
agent_is_the_caller() {
  local id calls
  sessions >"$TMP/sessions-after" || return 1
  calls="$(kubectl -n agentgateway logs -l gateway.networking.k8s.io/gateway-name=agentgateway --tail=-1 --since=15m \
    | grep 'route=agentregistry/agentregistry-mcp-actors ' | grep 'mcp.method.name=tools/call')" || true
  while read -r id; do
    grep -F "jwt.sub=actor/$EX_NAMESPACE/session-$id " <<<"$calls" | grep -E 'http.status=200 ' >"$TMP/calls" || continue
    sed -E "s|.*(jwt.sub=[^ ]+).*(gen_ai.tool.name=[^ ]+).*|    \1 \2|" "$TMP/calls" | sort -u >&2
    return 0
  done < <(comm -13 "$TMP/sessions-before" "$TMP/sessions-after")
  echo "    no registry call by the new session's actor in agentgateway's log" >&2
  return 1
}

# --- probe actors and an ordinary pod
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
read_only_tools() {
  local line; line="$(sed -n 's/^PROBE tools-list //p' "$TMP/allowed")"
  [[ "${line%% *}" == 200 ]] || return 1
  jq -r '"    " + ([.result.tools[].name] | sort | join(" "))' <<<"${line#* }" >&2
  jq -e '[.result.tools[].name] | length > 0 and all(test("^(list|get|registry)_"))' >/dev/null <<<"${line#* }"
}
refused_everywhere() { # <file> <status>
  local request
  for request in initialize tools-list read; do answers "$1" "$request" "^$2 " || return 1; done
}
probe_to() { probe_actor "$1" "$2" "$AUDIENCE" >"$TMP/$1"; }
pod_to() { probe_pod >"$TMP/pod"; }

registry_checks() {
  ex_log "The registry, read by $EX_USER (agentregistry-user, not a publisher)"
  check "the user signs in at $EX_REGISTRY_URL" reader_signs_in
  check "both entries are published as written in registry/entries.yaml" entries_published
  check "the user may not publish (403)" reader_refused POST
  check "the user may not unpublish (403)" reader_refused DELETE

  ex_log "The discovering agent"
  check "Agent $AGENT_REF is Ready (golden snapshot taken)" agent_ready
  sessions >"$TMP/sessions-before" || ex_die "cannot list $EX_USER's kagent sessions."
  check "it finds both entries and the server's URL in the registry" agent_discovers
  check "it read the registry as itself (its session's actor)" agent_is_the_caller

  ex_log "An actor of atespace $EX_NAMESPACE that ignores the Agent's tool list"
  check "the probe ran" probe_to allowed "$EX_NAMESPACE"
  check "it may read: list_agents answers" answers "$TMP/allowed" read '^200 .*"result"'
  check "the registry MCP server offers it only tools that read" read_only_tools
  check "it can't publish: the REST API refuses an actor's token (401)" answers "$TMP/allowed" publish '^401 '
  check "the server itself is out of the sandbox's reach" answers "$TMP/allowed" direct '^000 .*Could not resolve host'

  ex_log "Callers the platform didn't list"
  check "the probe ran as an actor of atespace $PROBE_OTHER_ATESPACE" probe_to other-atespace "$PROBE_OTHER_ATESPACE"
  check "another atespace is refused (403)" refused_everywhere "$TMP/other-atespace" 403
  check "the probe pod ran" pod_to
  check "no token is refused (401)" answers "$TMP/pod" gateway '^401 '
  check "NetworkPolicy: a direct call to the server times out" answers "$TMP/pod" server '^000 curl exit 28$'
}
