# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Polaris helpers for examples (pre-tenancy compromise: the Polaris root and the
# Keycloak admin). An example that writes Iceberg tables gets one Iceberg
# namespace in catalog `lakehouse` and nothing else (11-kafka-markets DESIGN §4.3):
#
#   Keycloak  realm role polaris-<app>-<role> (Polaris maps a `polaris-*` entry of
#             the token's `groups` claim to PRINCIPAL_ROLE:<app>-<role>), granted to
#             each client's service account and mapped into that client's tokens by
#             a client-level scope mapping and a client-level `groups` mapper
#             (operator clients have fullScopeAllowed false; the shared
#             microprofile-jwt scope stays untouched)
#   Polaris   principal role and catalog role <app>-<role>, with grants on the
#             namespace only, and a principal service-account-<app>-<client> per
#             client (Polaris principals are the Keycloak preferred_username)
#
# Polaris calls run in a one-shot pod in `polaris` (admitted by NetworkPolicy
# polaris-server; root credentials from Secret polaris-root-credentials), with
# _lib/polaris.py, the stdlib client the platform's polaris-config Job also uses.
#
#   ex_polaris_apply <ns> <grant...>      grant "<role>:<rw|ro> <client>..." (client
#                                         = the suffix after <app>-, e.g. spark)
#   ex_polaris_delete <ns> <grant...>     tables, views, namespace, roles, principals,
#                                         realm roles, and the tables' files under
#                                         lakehouse/warehouse/<ns>/ (dropped without purge)
#   ex_polaris_leftovers <ns> <grant...>  one line per object still present
#
#   EX_POLARIS_NAMESPACE polaris   EX_POLARIS_CATALOG lakehouse
#   EX_POLARIS_IMAGE ghcr.io/archistrate/images/python:3.13-slim
#   EX_POLARIS_WAREHOUSE lakehouse/warehouse (bucket/prefix of the catalog's base location)
# Needs _lib/keycloak.sh and _lib/rustfs.sh sourced first.
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_POLARIS_NAMESPACE:=polaris}"
: "${EX_POLARIS_CATALOG:=lakehouse}"
: "${EX_POLARIS_URL:=http://polaris.polaris.svc.cluster.local:8181}"
: "${EX_POLARIS_IMAGE:=ghcr.io/archistrate/images/python:3.13-slim}"
: "${EX_POLARIS_WAREHOUSE:=lakehouse/warehouse}"
_EX_POLARIS_PY="$(dirname "${BASH_SOURCE[0]}")/polaris.py"

# Privileges on the namespace (Polaris names). Write implies read; neither may
# create or drop namespaces, or reach another namespace.
_EX_POLARIS_RO=(NAMESPACE_READ_PROPERTIES NAMESPACE_LIST TABLE_LIST TABLE_READ_PROPERTIES TABLE_READ_DATA)
_EX_POLARIS_RW=("${_EX_POLARIS_RO[@]}" TABLE_CREATE TABLE_WRITE_PROPERTIES TABLE_WRITE_DATA)

ex_polaris_role() { printf '%s-%s' "$EX_APP" "$1"; }
ex_polaris_realm_role() { printf 'polaris-%s-%s' "$EX_APP" "$1"; }

# _ex_polaris_plan <ns> <grant...>: the JSON plan polaris.py reads.
_ex_polaris_plan() {
  local ns="$1" grant role access privileges clients roles="[]"; shift
  for grant in "$@"; do
    read -r role clients <<<"$grant"
    access="${role##*:}"; role="${role%%:*}"
    case "$access" in
      rw) privileges="$(printf '%s\n' "${_EX_POLARIS_RW[@]}" | jq -R . | jq -sc .)" ;;
      ro) privileges="$(printf '%s\n' "${_EX_POLARIS_RO[@]}" | jq -R . | jq -sc .)" ;;
      *) ex_die "bad Polaris grant (access must be rw or ro): $grant" ;;
    esac
    roles="$(jq -c --arg name "$(ex_polaris_role "$role")" --argjson p "$privileges" --arg app "$EX_APP" \
      --arg clients "$clients" \
      '. + [{name: $name, privileges: $p,
             principals: ($clients | split(" ") | map(select(. != "") | "service-account-\($app)-\(.)"))}]' <<<"$roles")"
  done
  jq -cn --arg catalog "$EX_POLARIS_CATALOG" --arg ns "$ns" --argjson roles "$roles" \
    '{catalog: $catalog, namespace: $ns, roles: $roles}'
}

# _ex_polaris_run <action> <plan>: polaris.py <action> in a pod; prints its output.
_ex_polaris_run() {
  local action="$1" plan="$2" pod phase deadline
  pod="ex-$EX_NAME-polaris-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
  jq -n --arg pod "$pod" --arg ns "$EX_POLARIS_NAMESPACE" --arg lbl "$EX_NAME_LABEL" --arg name "$EX_NAME" \
    --arg image "$EX_POLARIS_IMAGE" --arg url "$EX_POLARIS_URL" --arg plan "$plan" --arg action "$action" \
    --rawfile script "$_EX_POLARIS_PY" '{
      apiVersion: "v1", kind: "Pod",
      metadata: {name: $pod, namespace: $ns, labels: {($lbl): $name}},
      spec: {
        restartPolicy: "Never", automountServiceAccountToken: false,
        securityContext: {runAsNonRoot: true, runAsUser: 65534, seccompProfile: {type: "RuntimeDefault"}},
        containers: [{
          name: "polaris", image: $image, command: ["python3", "-c", $script, $action],
          env: [
            {name: "POLARIS_URL", value: $url}, {name: "POLARIS_REALM", value: "POLARIS"},
            {name: "PYTHONDONTWRITEBYTECODE", value: "1"}, {name: "EX_POLARIS_PLAN", value: $plan},
            {name: "POLARIS_ROOT_CLIENT_ID", valueFrom: {secretKeyRef: {name: "polaris-root-credentials", key: "client-id"}}},
            {name: "POLARIS_ROOT_CLIENT_SECRET", valueFrom: {secretKeyRef: {name: "polaris-root-credentials", key: "client-secret"}}}
          ],
          resources: {requests: {cpu: "10m", memory: "32Mi"}, limits: {cpu: "200m", memory: "128Mi"}},
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: ["ALL"]}}
        }]
      }}' | kubectl apply -f - >/dev/null || return 1
  deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    phase="$(kubectl -n "$EX_POLARIS_NAMESPACE" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
    sleep 2
  done
  kubectl -n "$EX_POLARIS_NAMESPACE" logs "$pod" 2>/dev/null || true
  kubectl -n "$EX_POLARIS_NAMESPACE" delete pod "$pod" --wait=true --timeout=60s >/dev/null 2>&1 || true
  [[ "$phase" == Succeeded ]]
}

# _ex_kc_client_uuid <clientId>: Keycloak's internal id of the client.
_ex_kc_client_uuid() {
  ex_kcadm get clients -r "$EX_KC_REALM" -q "clientId=$1" --fields id,clientId \
    | jq -r --arg c "$1" '.[] | select(.clientId == $c) | .id' | head -1
}

# _ex_kc_groups_mapper <client uuid> <clientId>: the client's own `groups` claim
# (realm roles, filtered by its scope mappings). Requesting microprofile-jwt isn't
# enough: Keycloak applies a client scope with role scope mappings only to a subject
# holding one of those roles, and these service accounts hold only polaris-<app>-*.
_ex_kc_groups_mapper() {
  local cid="$1" client="$2"
  if ! ex_kcadm get "clients/$cid/protocol-mappers/models" -r "$EX_KC_REALM" \
       | jq -e 'any(.[]; .name == "groups")' >/dev/null; then
    ex_kcadm create "clients/$cid/protocol-mappers/models" -r "$EX_KC_REALM" -b '{
      "name": "groups", "protocol": "openid-connect", "protocolMapper": "oidc-usermodel-realm-role-mapper",
      "config": {"claim.name": "groups", "multivalued": "true", "jsonType.label": "String",
                 "access.token.claim": "true", "id.token.claim": "false", "introspection.token.claim": "true",
                 "userinfo.token.claim": "false"}}' >/dev/null
  fi
  ex_ok "$client's tokens carry its realm roles in \`groups\` (Polaris' principal-role claim)"
}

ex_polaris_apply() {
  local ns="$1" grant role clients client cid rid; shift
  for grant in "$@"; do
    read -r role clients <<<"$grant"
    role="${role%%:*}"
    ex_kc_role_ensure "$(ex_polaris_realm_role "$role")" "Polaris principal role $(ex_polaris_role "$role") (example $EX_NAME)"
    rid="$(ex_kcadm get "roles/$(ex_polaris_realm_role "$role")" -r "$EX_KC_REALM" --fields id | jq -r .id)"
    for client in $clients; do
      ex_kc_sa_grant "$EX_APP-$client" "$(ex_polaris_realm_role "$role")"
      cid="$(_ex_kc_client_uuid "$EX_APP-$client")"
      [[ -n "$cid" ]] || ex_die "Keycloak client $EX_APP-$client not found."
      ex_kcadm create "clients/$cid/scope-mappings/realm" -r "$EX_KC_REALM" \
        -b "[{\"id\": \"$rid\", \"name\": \"$(ex_polaris_realm_role "$role")\"}]" >/dev/null
      ex_ok "$(ex_polaris_realm_role "$role") mapped into $EX_APP-$client's tokens"
      _ex_kc_groups_mapper "$cid" "$EX_APP-$client"
    done
  done
  _ex_polaris_run apply "$(_ex_polaris_plan "$ns" "$@")" | sed 's/^/    polaris: /' >&2 \
    || ex_die "Polaris objects for $EX_POLARIS_CATALOG.$ns failed (pod output above)."
  ex_ok "Polaris namespace $EX_POLARIS_CATALOG.$ns, $# role(s) and their principals"
}

ex_polaris_delete() {
  local ns="$1" grant role; shift
  _ex_polaris_run delete "$(_ex_polaris_plan "$ns" "$@")" | sed 's/^/    polaris: /' >&2 \
    || ex_die "deleting the Polaris objects of $EX_POLARIS_CATALOG.$ns failed (pod output above)."
  _ex_rustfs_run "rc rm --recursive --force root/$EX_POLARIS_WAREHOUSE/$ns/ >/tmp/rm.log 2>&1 || true; echo \"\$(grep -c . /tmp/rm.log || true) lines from rc rm\"" \
    | sed 's/^/    rustfs: /' >&2 || ex_die "removing $EX_POLARIS_WAREHOUSE/$ns/ failed (rc pod output above)."
  for grant in "$@"; do
    read -r role _ <<<"$grant"
    ex_kc_role_delete "$(ex_polaris_realm_role "${role%%:*}")"
  done
  ex_ok "Polaris namespace $EX_POLARIS_CATALOG.$ns, its roles, principals and files deleted"
}

ex_polaris_leftovers() {
  local ns="$1" grant role; shift
  _ex_polaris_run leftovers "$(_ex_polaris_plan "$ns" "$@")" || echo "polaris: leftover query failed"
  for grant in "$@"; do
    read -r role _ <<<"$grant"
    role="$(ex_polaris_realm_role "${role%%:*}")"
    ! ex_kc_role_exists "$role" || echo "keycloak realm role $role"
  done
  _ex_rustfs_run "rc ls --recursive root/$EX_POLARIS_WAREHOUSE/$ns/ 2>/dev/null | head -3 | sed 's|^|rustfs object $EX_POLARIS_WAREHOUSE/$ns/ |' || true" \
    || echo "rustfs: leftover query failed"
}
