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
#   ex_registry_apply <file>       POST   /v0/apply
#   ex_registry_delete <file>      DELETE /v0/apply
#   ex_registry_leftovers <file>   one line per entry of <file> still present
#
# Writes need realm role agentregistry-publisher (group agentregistry-admins).
#   ARCTL_API_TOKEN       bearer token; if unset, the platform's
#                         scripts/agentregistry/agentregistry-token.sh runs the
#                         device flow (prompts on stderr). Tokens live 5 min.
#   EX_REGISTRY_URL       https://agentregistry.kind.archistrate.dev
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_REGISTRY_URL:=https://agentregistry.kind.archistrate.dev}"

_EX_REGISTRY_BODY="${TMPDIR:-/tmp}/ex-registry-$$.body"

# Run in the calling shell (not in $(...)), so the token is fetched once.
_ex_registry_login() {
  ex_require curl yq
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
  cat "$_EX_REGISTRY_BODY" >&2 2>/dev/null; rm -f "$_EX_REGISTRY_BODY"
  ex_die "$1"
}

ex_registry_apply() {
  local file="$1" code
  _ex_registry_login
  code="$(_ex_registry_call POST /v0/apply "$file")"
  [[ "$code" == 2* ]] || _ex_registry_fail "registry apply of $file returned HTTP $code."
  rm -f "$_EX_REGISTRY_BODY"
  ex_ok "registry entries applied from ${file#"$EX_REPO_ROOT"/}"
}

ex_registry_delete() {
  local file="$1" code
  _ex_registry_login
  code="$(_ex_registry_call DELETE /v0/apply "$file")"
  [[ "$code" == 2* || "$code" == 404 ]] || _ex_registry_fail "registry delete of $file returned HTTP $code."
  rm -f "$_EX_REGISTRY_BODY"
  ex_ok "registry entries deleted from ${file#"$EX_REPO_ROOT"/}"
}

ex_registry_leftovers() {
  local file="$1" kind name code
  _ex_registry_login
  while read -r kind name; do
    [[ -z "$kind" || "$kind" == "null" ]] && continue
    code="$(_ex_registry_call GET "/v0/${kind,,}s/$name")"
    [[ "$code" == 404 ]] || printf 'agent registry %s/%s (HTTP %s)\n' "$kind" "$name" "$code"
  done < <(yq -r '[.kind, .metadata.name] | join(" ")' "$file")
  rm -f "$_EX_REGISTRY_BODY"
}
