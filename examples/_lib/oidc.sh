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
#   ex_oidc_device_token <client> [approve-command...]
#       An access token for a person at a command line (device flow, public client,
#       realm roles in `groups`). Without a command it shows the sign-in URL and
#       waits; with one it runs `<command> <sign-in URL>`, which must approve.
#   ex_oidc_device_approve <user> <password> <sign-in URL>
#       Approves a device sign-in as this user by posting Keycloak's login and
#       consent forms, for example:
#       ex_oidc_device_token <client> ex_oidc_device_approve <user> <password>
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

# _ex_oidc_form <page>: the URL its first form posts to, empty if there is none.
_ex_oidc_form() {
  grep -o '<form[^>]*action="[^"]*"' <<<"$1" | head -1 | sed -E 's/.*action="([^"]*)".*/\1/; s/&amp;/\&/g' || true
}

ex_oidc_browser() {
  local app="${1%/}" user="$2" password="$3" jar="$4" page action
  : >"$jar"
  page="$(_ex_oidc_curl -L -c "$jar" -b "$jar" "$app/oauth2/start?rd=%2F")" \
    || ex_die "cannot reach $app/oauth2/start."
  action="$(_ex_oidc_form "$page")"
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

ex_oidc_device_token() {
  local client="$1" endpoint="$EX_OIDC_ISSUER/protocol/openid-connect" device code url interval deadline answer error
  shift
  device="$(_ex_oidc_curl "$endpoint/auth/device" --data-urlencode "client_id=$client" -d "scope=openid microprofile-jwt")" \
    || ex_die "cannot reach $endpoint."
  code="$(jq -r '.device_code // empty' <<<"$device" 2>/dev/null || true)"
  [[ -n "$code" ]] || ex_die "Keycloak refused a device sign-in for client $client: ${device:0:300}"
  url="$(jq -r .verification_uri_complete <<<"$device")"
  interval="$(jq -r '.interval // 5' <<<"$device")"
  deadline=$((SECONDS + $(jq -r '.expires_in // 600' <<<"$device")))
  if (( $# )); then
    "$@" "$url" || ex_die "the device sign-in for client $client was not approved."
  else
    printf 'Open %s and sign in (code %s).\n' "$url" "$(jq -r .user_code <<<"$device")" >&2
  fi
  while (( SECONDS < deadline )); do
    answer="$(_ex_oidc_curl "$endpoint/token" --data-urlencode "client_id=$client" --data-urlencode "device_code=$code" \
      -d grant_type=urn:ietf:params:oauth:grant-type:device_code)" || answer=""
    error="$(jq -r 'if .access_token then "none" else .error // "unknown" end' <<<"$answer" 2>/dev/null || echo unknown)"
    case "$error" in
      none) jq -r .access_token <<<"$answer"; return 0 ;;
      authorization_pending) ;;
      slow_down) interval=$((interval + 5)) ;;
      *) ex_die "the device sign-in for client $client failed: ${answer:-no answer}" ;;
    esac
    sleep "$interval"
  done
  ex_die "the device sign-in for client $client timed out."
}

ex_oidc_device_approve() {
  local user="$1" password="$2" url="$3" jar page action code
  jar="$(mktemp)"
  # Each form is on the page the previous answer redirects to.
  page="$(_ex_oidc_curl -L -c "$jar" -b "$jar" "$url")" || page=""
  action="$(_ex_oidc_form "$page")"
  [[ -z "$action" ]] || page="$(_ex_oidc_curl -L -c "$jar" -b "$jar" "$action" \
    --data-urlencode "username=$user" --data-urlencode "password=$password" -d credentialId=)" || page=""
  if ! grep -q 'name="accept"' <<<"$page"; then
    rm -f "$jar"
    echo "    no consent form after the sign-in of $user (wrong password, or an expired code?)" >&2
    return 1
  fi
  action="$(_ex_oidc_form "$page")"
  [[ "$action" == http* ]] || action="$(sed -E 's#^(https?://[^/]+).*#\1#' <<<"$EX_OIDC_ISSUER")$action"
  code="$(grep -o '<input[^>]*name="code"[^>]*>' <<<"$page" | sed -E 's/.*value="([^"]*)".*/\1/' || true)"
  _ex_oidc_curl -L -c "$jar" -b "$jar" -o /dev/null "$action" --data-urlencode "code=$code" -d accept=Yes || true
  rm -f "$jar"
}
