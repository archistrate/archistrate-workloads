# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Scripted OIDC sign-in for examples, generalised from the platform's
# scripts/kagent/lib-kagent-user.sh: a throwaway user signs in by posting
# Keycloak's login form (authorization-code flow; no password grant).
#
#   ex_oidc_browser <app-url> <user> <password> <jar>
#       Walks the browser path through an oauth2-proxy at <app-url>:
#       /oauth2/start -> Keycloak login form -> credentials -> /oauth2/callback
#       -> the app. Prints the final HTTP status: 200 when oauth2-proxy admits
#       the user (session cookie left in <jar>), 403 when its allowed groups
#       refuse them. Later ex_oidc_get calls with the same <jar> reuse it.
#   ex_oidc_get <url> <jar> <body-file>
#                                   GET with the session: the body into <body-file>,
#                                   the HTTP status on stdout (000: no response)
#   ex_oidc_client_token <client> <secret>
#       A client-credentials access token from the realm (machine identities).
#
#   EX_OIDC_ISSUER   https://iam.kind.archistrate.dev/realms/platform
#   EX_OIDC_CURL     extra curl options, e.g. "--cacert ~/kind-ca.pem" (TLS is
#                    verified with the system store by default; `use-cluster.sh
#                    trust-ca` adds the per-machine kind CA to it)
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_OIDC_ISSUER:=https://iam.kind.archistrate.dev/realms/platform}"
: "${EX_OIDC_CURL:=}"

_ex_oidc_curl() {
  local extra=()
  # shellcheck disable=SC2206  # EX_OIDC_CURL is a list of curl options
  [[ -n "$EX_OIDC_CURL" ]] && extra=($EX_OIDC_CURL)
  curl -sS --max-time 30 "${extra[@]}" "$@"
}

ex_oidc_browser() {
  local app="${1%/}" user="$2" password="$3" jar="$4" page action
  : >"$jar"
  page="$(_ex_oidc_curl -L -c "$jar" -b "$jar" "$app/oauth2/start?rd=%2F")" \
    || ex_die "cannot reach $app/oauth2/start."
  action="$(grep -o '<form[^>]*action="[^"]*"' <<<"$page" | head -1 | sed -E 's/.*action="([^"]*)".*/\1/; s/&amp;/\&/g' || true)"
  [[ -n "$action" ]] || ex_die "no Keycloak login form behind $app (oauth2-proxy or the issuer unreachable?)."
  _ex_oidc_curl -L -c "$jar" -b "$jar" -o /dev/null -w '%{http_code}\n' "$action" \
    --data-urlencode "username=$user" --data-urlencode "password=$password" -d credentialId=
}

ex_oidc_get() {
  _ex_oidc_curl -c "$2" -b "$2" -H 'Accept: application/json' -o "$3" -w '%{http_code}\n' "$1" || echo 000
}

ex_oidc_client_token() {
  _ex_oidc_curl "$EX_OIDC_ISSUER/protocol/openid-connect/token" -d grant_type=client_credentials \
    --data-urlencode "client_id=$1" --data-urlencode "client_secret=$2" | jq -r '.access_token // empty'
}
