# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Agent Registry helpers (pre-tenancy compromise: entries are written with the
# operator's own token, not by Argo CD).
#
# Entries are a multi-document YAML stream of registry v1alpha1 resources
# (kind: Agent | MCPServer | Prompt | Skill | Model ..., metadata.name). The
# registry's POST /v0/apply creates or updates them and DELETE /v0/apply
# removes them, so one file drives both directions. Keep it in
# <example>/registry/, not prereq/ (kubectl applies everything in prereq/).
#
#   ex_registry_apply <file>       POST   /v0/apply; dies unless every entry was applied
#   ex_registry_delete <file>      DELETE /v0/apply; an entry that is already gone is fine
#   ex_registry_leftovers <file>   one line per entry of <file> still present
#   ex_registry_entries <file>     "<kind> <name>" per entry
#   ex_registry_path <kind> <name> its API path, e.g. /v0/mcpservers/<name>
#
# /v0/apply answers HTTP 200 even when entries fail (each has its own status in
# .results), so the HTTP status alone proves nothing.
#
# Writes need realm role agentregistry-publisher (group agentregistry-admins).
#   ARCTL_API_TOKEN       bearer token; if unset, the platform's
#                         scripts/agentregistry/agentregistry-token.sh runs the
#                         device flow (prompts on stderr). Tokens live 5 min,
#                         so make all registry calls of a script together, and
#                         the first one in the script's own shell, not in $(...).
#   EX_REGISTRY_URL       https://agentregistry.kind.archistrate.dev
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_REGISTRY_URL:=https://agentregistry.kind.archistrate.dev}"

_EX_REGISTRY_BODY="${TMPDIR:-/tmp}/ex-registry-$$.body"

# Run in the calling shell (not in $(...)), so the token is fetched once.
_ex_registry_login() {
  ex_require curl jq yq
  [[ -n "${ARCTL_API_TOKEN:-}" ]] && return 0
  ARCTL_API_TOKEN="$("$(ex_platform_script scripts/agentregistry/agentregistry-token.sh)")" \
    || ex_die "could not get an Agent Registry token."
  export ARCTL_API_TOKEN
}

# _ex_registry_call <method> <path> [file]: prints the HTTP status; the body goes to $_EX_REGISTRY_BODY.
_ex_registry_call() {
  local method="$1" path="$2" file="${3:-}"
  local args=(-sS -o "$_EX_REGISTRY_BODY" -w '%{http_code}' -X "$method" -H "Authorization: Bearer $ARCTL_API_TOKEN")
  [[ -n "$file" ]] && args+=(-H 'Content-Type: application/yaml' --data-binary "@$file")
  curl "${args[@]}" "$EX_REGISTRY_URL$path"
}

_ex_registry_fail() {
  { cat "$_EX_REGISTRY_BODY"; echo; } >&2 2>/dev/null; rm -f "$_EX_REGISTRY_BODY"
  ex_die "$1"
}

# _ex_registry_failures <regex>: the failed entries of the last /v0/apply answer
# whose error doesn't match <regex>, one line each.
_ex_registry_failures() {
  jq -r --arg ok "$1" '.results[] | select(.status == "failed" and ((.error // "") | test($ok) | not))
    | "\(.kind // "?")/\(.name // "?"): \(.error // "no reason given")"' "$_EX_REGISTRY_BODY"
}

# _ex_registry_batch <method> <file> <regex of errors to accept>
_ex_registry_batch() {
  local method="$1" file="$2" accept="$3" code failed
  _ex_registry_login
  code="$(_ex_registry_call "$method" /v0/apply "$file")" || ex_die "cannot reach $EX_REGISTRY_URL."
  case "$code" in
    2*) ;;
    401|403) _ex_registry_fail "$method /v0/apply returned HTTP $code: the token has expired, or its user lacks realm role agentregistry-publisher." ;;
    *) _ex_registry_fail "$method /v0/apply of $file returned HTTP $code." ;;
  esac
  [[ "$(jq '.results | length' "$_EX_REGISTRY_BODY" 2>/dev/null)" == "$(ex_registry_entries "$file" | wc -l)" ]] \
    || _ex_registry_fail "$method /v0/apply did not report on every entry of $file."
  failed="$(_ex_registry_failures "$accept")"
  [[ -z "$failed" ]] || { rm -f "$_EX_REGISTRY_BODY"; ex_die "$method /v0/apply of $file failed for: $failed"; }
  rm -f "$_EX_REGISTRY_BODY"
}

ex_registry_apply() {
  _ex_registry_batch POST "$1" '^$'
  ex_ok "registry entries applied from ${1#"$EX_REPO_ROOT"/}"
}

ex_registry_delete() {
  _ex_registry_batch DELETE "$1" '^not found: '
  ex_ok "registry entries deleted from ${1#"$EX_REPO_ROOT"/}"
}

ex_registry_entries() { yq -N -r '[.kind, .metadata.name] | join(" ")' "$1"; }
ex_registry_path() { printf '/v0/%ss/%s\n' "${1,,}" "$2"; }

ex_registry_leftovers() {
  local file="$1" kind name code
  _ex_registry_login
  while read -r kind name; do
    code="$(_ex_registry_call GET "$(ex_registry_path "$kind" "$name")")" || code="no answer"
    [[ "$code" == 404 ]] || printf 'agent registry %s/%s (HTTP %s)\n' "$kind" "$name" "$code"
  done < <(ex_registry_entries "$file")
  rm -f "$_EX_REGISTRY_BODY"
}
