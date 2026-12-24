#!/usr/bin/env bash
# Tests of the sign-ins in _lib/oidc.sh against a stand-in Keycloak (fake_oidc.py).
set -euo pipefail
TESTS="$(cd "$(dirname "$0")" && pwd)"
TMP="$(mktemp -d)"
python3 "$TESTS/fake_oidc.py" >"$TMP/port" & PID=$!
trap 'kill "$PID" 2>/dev/null; rm -rf "$TMP"' EXIT
for _ in $(seq 50); do [[ -s "$TMP/port" ]] && break; sleep 0.1; done
EX_OIDC_ISSUER="http://127.0.0.1:$(<"$TMP/port")/realms/test"
export EX_OIDC_ISSUER

# Each call runs in its own shell, because ex_die exits. `sleep` is not waited for.
# shellcheck disable=SC2317,SC2329  # `sleep` is called by the library
lib() { (source "$TESTS/../oidc.sh"; sleep() { :; }; "$@") 2>&1; }
expect() { # <description> <exit status> <regex of the whole output> <command...>
  local description="$1" want="$2" pattern="$3" out rc=0; shift 3
  out="$(lib "$@")" || rc=$?
  if [[ "$rc" == "$want" && "$out" =~ $pattern ]]; then echo "  ok   $description"; return; fi
  echo "  FAIL $description (exit $rc): $out" >&2; exit 1
}

approve=(ex_oidc_device_approve alice "right & proper")
expect "login and consent give the token, and nothing else" 0 '^the-token$' ex_oidc_device_token cli "${approve[@]}"
expect "it keeps polling while the sign-in is pending" 0 '^the-token$' ex_oidc_device_token pending "${approve[@]}"
expect "a wrong password is not approved" 1 'no consent form.*alice.*was not approved' \
  ex_oidc_device_token cli ex_oidc_device_approve alice wrong
expect "a refused grant ends at once" 1 'failed:.*access_denied' ex_oidc_device_token denied "${approve[@]}"
expect "a client without the device flow is reported" 1 'refused a device sign-in for client off.*unauthorized_client' \
  ex_oidc_device_token off "${approve[@]}"
expect "a person gets the URL and the code" 1 'Open http.*user_code=U-1 and sign in \(code U-1\)' ex_oidc_device_token denied

# shellcheck disable=SC2031  # lib() sources oidc.sh in a subshell on purpose
browser() { ex_oidc_browser "${EX_OIDC_ISSUER%/realms/*}" alice "$1" "$TMP/jar" && grep -c signed-in "$TMP/jar"; }
expect "the browser path signs in and keeps the session" 0 '^200.1$' browser "right & proper"
expect "but not with a wrong password" 1 '^200.0$' browser wrong
