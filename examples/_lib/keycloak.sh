# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Keycloak helpers for examples (pre-tenancy compromise: admin credentials).
#
# An example's OIDC client is a KeycloakOIDCClient in namespace `keycloak`,
# listed in its prereq/ and labelled like every example object, so
# ex_prereq_delete removes it and ex_leftovers sees it. What the CR can't
# express is done here with kcadm, run inside the Keycloak pod with the
# bootstrap admin (the same mechanism as the platform's
# scripts/bootstrap/sync-keycloak-realm.sh):
#
#   ex_kcadm <args...>                       raw kcadm against realm admin
#   ex_kc_role_ensure <role> [description]   create a realm role if missing
#   ex_kc_role_delete <role>                 delete a realm role if present
#   ex_kc_role_exists <role>                 exit 0 if the realm role exists
#   ex_kc_sa_grant <clientId> <role...>      grant realm roles to a client's service account
#   ex_kc_sync_realm [args...]               run the platform's realm sync (kind)
#
#   EX_KC_NAMESPACE  keycloak   EX_KC_REALM  platform
# Each kcadm call starts a JVM. Call ex_kc_login once in the script's own shell
# (not inside $(...)) first, so the pod lookup and login happen only once.
# Realm roles an example creates are named ex-<NN-name>-* so its
# ex_extra_leftovers can find them.
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_KC_NAMESPACE:=keycloak}"
: "${EX_KC_REALM:=platform}"
_EX_KC_CONFIG="/tmp/kcadm-examples.config"
_EX_KC_POD=""

ex_kc_login() {
  [[ -n "$_EX_KC_POD" ]] && return 0
  _EX_KC_POD="$(kubectl -n "$EX_KC_NAMESPACE" get pods -l app.kubernetes.io/name=keycloak \
    -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' \
    | awk '$2=="True"{print $1; exit}')"
  [[ -n "$_EX_KC_POD" ]] || ex_die "no Ready Keycloak pod in namespace $EX_KC_NAMESPACE."
  local user password
  user="$(kubectl -n "$EX_KC_NAMESPACE" get secret keycloak-bootstrap-admin -o jsonpath='{.data.username}' | base64 -d)"
  password="$(kubectl -n "$EX_KC_NAMESPACE" get secret keycloak-bootstrap-admin -o jsonpath='{.data.password}' | base64 -d)"
  ex_kcadm config credentials --server http://localhost:8080 --realm master \
    --user "$user" --password "$password" >/dev/null || ex_die "kcadm login failed."
}

# kcadm writes progress to stderr; show it only when a call fails.
ex_kcadm() {
  [[ "${1:-}" == "config" ]] || ex_kc_login
  local errf rc=0
  errf="$(mktemp)"
  kubectl -n "$EX_KC_NAMESPACE" exec "$_EX_KC_POD" -- /opt/keycloak/bin/kcadm.sh "$@" \
    --config "$_EX_KC_CONFIG" 2>"$errf" || rc=$?
  (( rc == 0 )) || cat "$errf" >&2
  rm -f "$errf"
  return "$rc"
}

ex_kc_role_exists() {
  ex_kcadm get "roles/$1" -r "$EX_KC_REALM" --fields name >/dev/null 2>&1
}

ex_kc_role_ensure() {
  local role="$1" description="${2:-Created by example $EX_NAME}"
  if ex_kc_role_exists "$role"; then ex_ok "realm role $role exists"; return 0; fi
  ex_kcadm create roles -r "$EX_KC_REALM" -s "name=$role" -s "description=$description" >/dev/null
  ex_ok "realm role $role created"
}

ex_kc_role_delete() {
  local role="$1"
  if ! ex_kc_role_exists "$role"; then ex_ok "realm role $role already absent"; return 0; fi
  ex_kcadm delete "roles/$role" -r "$EX_KC_REALM" >/dev/null
  ex_ok "realm role $role deleted"
}

ex_kc_sa_grant() {
  local client="$1"; shift
  local role
  for role in "$@"; do
    ex_kcadm add-roles -r "$EX_KC_REALM" --uusername "service-account-$client" --rolename "$role" >/dev/null
    ex_ok "granted $role to service-account-$client"
  done
}

# ex_kc_example_roles: realm roles named ex-<NN-name>-* (for ex_extra_leftovers).
ex_kc_example_roles() {
  ex_kcadm get roles -r "$EX_KC_REALM" --fields name --format csv --noquotes \
    | grep -E "^ex-$EX_NAME(-|$)" | sed 's/^/keycloak realm role /' || true
}

ex_kc_sync_realm() {
  "$(ex_platform_script scripts/bootstrap/sync-keycloak-realm.sh)" kind "$@"
}
