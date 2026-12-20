# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Agent Substrate helpers: read-only `kubectl ate` as the break-glass bootstrap
# owner ate-system/substrate-admin (platform platforms/substrate/README.md §4).
#
#   ex_ate_login                       mint a 20-minute substrate-admin token
#                                      (kept in memory, piped as --token-file -)
#   ex_ate <args...>                   kubectl ate with that token
#   ex_ate_objects <kind> <atespace>   one compact JSON object per line;
#                                      kind: actor | actor-template | tag
#   ex_ate_agent_objects <atespace> <agent> [template-uid...]
#                                      "<kind> <atespace>/<name>" for each Substrate
#                                      object of a kagent Agent: its actor templates
#                                      (<agent>-<12 hex>), the tags made from them
#                                      (status.actorTemplateUid) and the actors running
#                                      them (actorTemplate.name; a golden actor is named
#                                      by its template's uid). Extra uids cover
#                                      templates that are already gone.
#   ex_ate_template_uids <atespace> <agent>
#                                      the uids of the Agent's actor templates
#
# kagent compiles an Agent in namespace N into an actor template <agent>-<hash>
# and a golden snapshot tag (named by uid) in atespace N; each session is an
# actor session-<id> there.
# Call ex_ate_login once in the script's own shell (not inside $(...)).
#   Needs: kubectl-ate (platform scripts/prereqs/install-kubectl-ate.sh).
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

_EX_ATE_TOKEN=""

ex_ate_login() {
  [[ -n "$_EX_ATE_TOKEN" ]] && return 0
  kubectl ate --version >/dev/null 2>&1 \
    || ex_die "kubectl-ate is required (archistrate-platform scripts/prereqs/install-kubectl-ate.sh)."
  _EX_ATE_TOKEN="$(kubectl -n ate-system create token substrate-admin --audience api.ate-system.svc --duration 20m)" \
    || ex_die "cannot mint a substrate-admin token (ate-system/substrate-admin)."
}

ex_ate() {
  ex_ate_login
  printf '%s' "$_EX_ATE_TOKEN" | kubectl ate --token-file - "$@"
}

ex_ate_objects() {
  local kind="$1" atespace="$2" out
  out="$(ex_ate get "$kind" -a "$atespace" -o json)" || return 1
  [[ -n "$out" ]] || return 0
  # Accept a list ({items|<plural>: [...]}, a bare array) or a stream of objects.
  jq -c 'if type == "array" then .[]
         elif type == "object" and (.metadata | type) != "object" and ([.[] | arrays] | length) > 0 then (.[] | arrays | .[])
         elif type == "object" then .
         else empty end' <<<"$out"
}

ex_ate_template_uids() {
  local atespace="$1" agent="$2" objects
  objects="$(ex_ate_objects actor-template "$atespace")" || return 1
  [[ -n "$objects" ]] || return 0
  jq -r --arg re "^$agent-[0-9a-f]{12}$" 'select((.metadata.name // "") | test($re)) | .metadata.uid' <<<"$objects"
}

ex_ate_agent_objects() {
  local atespace="$1" agent="$2"; shift 2
  local templates tags actors uids
  templates="$(ex_ate_objects actor-template "$atespace")" || return 1
  tags="$(ex_ate_objects tag "$atespace")" || return 1
  actors="$(ex_ate_objects actor "$atespace")" || return 1
  uids="$( { printf '%s\n' "$@"; [[ -z "$templates" ]] || jq -r --arg re "^$agent-[0-9a-f]{12}$" \
    'select((.metadata.name // "") | test($re)) | .metadata.uid' <<<"$templates"; } | jq -Rsc 'split("\n") | map(select(. != ""))')"
  [[ -z "$templates" ]] || jq -r --arg re "^$agent-[0-9a-f]{12}$" --arg a "$atespace" \
    'select((.metadata.name // "") | test($re)) | "actor-template \($a)/\(.metadata.name)"' <<<"$templates"
  [[ -z "$tags" ]] || jq -r --argjson u "$uids" --arg a "$atespace" \
    'select(.status.actorTemplateUid as $t | $u | index($t)) | "tag \($a)/\(.metadata.name)"' <<<"$tags"
  [[ -z "$actors" ]] || jq -r --argjson u "$uids" --arg re "^$agent-[0-9a-f]{12}$" --arg a "$atespace" \
    'select(((.actorTemplate.name // "") | test($re)) or (.metadata.name as $n | $u | index($n)))
     | "actor \($a)/\(.metadata.name)"' <<<"$actors"
}
