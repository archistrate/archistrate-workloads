#!/usr/bin/env bash
# Tear down example 04-registry and prove nothing is left. Idempotent.
#
# The registry entries go first, as you (device-flow sign-in): if you may not
# unpublish, nothing else has been touched. Then the order of 02-mcp-actor-jwt
# (platform ADR 0008 decision 4): the user's kagent sessions, which only their
# creator can delete and which pin the Agent's Substrate objects; the
# Application; the user. kagent's GC (1-minute sweep) deletes the rest.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_log "Unpublishing from $EX_REGISTRY_URL"
ex_registry_delete "$ENTRIES"
# Checked now, not at the end: the token lives 5 minutes.
REGISTRY_LEFTOVERS="$(ex_registry_leftovers "$ENTRIES")"

ex_kc_login
ex_ate_login
# Tags reference their template by uid: remember the uids before the GC
# deletes the templates, so an orphaned tag still counts as a leftover.
mapfile -t TEMPLATE_UIDS < <(ex_ate_template_uids "$EX_NAMESPACE" "$AGENT")

probes_delete || ex_die "could not delete the probes of an interrupted verify.sh."

ex_log "Deleting $EX_USER's kagent sessions"
if [[ -n "$(ex_kc_user_id "$EX_USER")" ]]; then
  password="$(user_password)"
  if [[ -z "$password" ]]; then
    # An interrupted teardown lost the Secret: give the user a fresh password.
    password="$(new_password)"
    store_password "$password"
    ex_kc_user_ensure "$EX_USER" "$password" "${EX_USER_GROUPS[@]}"
  fi
  ex_kagent_sessions "$EX_USER" "$password" delete
else
  ex_ok "Keycloak user $EX_USER absent: no sessions to delete"
fi

ex_app_delete
ex_prereq_delete
ex_kc_user_delete "$EX_USER"
kubectl -n "$EX_NAMESPACE" delete secret "$EX_USER_SECRET" --ignore-not-found >/dev/null
ex_ok "Secret $EX_NAMESPACE/$EX_USER_SECRET deleted"

# Out-of-cluster state for ex_leftovers: registry entries, the user, the Agent's
# Substrate objects, probes, and pods (the worker pod carries no example label). The platform owns
# the namespace and its (then empty) atespace.
ex_extra_leftovers() {
  [[ -z "$REGISTRY_LEFTOVERS" ]] || printf '%s\n' "$REGISTRY_LEFTOVERS"
  [[ -z "$(ex_kc_user_id "$EX_USER")" ]] || echo "keycloak user $EX_USER"
  agent_objects "${TEMPLATE_UIDS[@]}" || echo "substrate atespace $EX_NAMESPACE: query failed"
  probe_leftovers
  kubectl -n "$EX_NAMESPACE" get pods -o name | sed 's/^/kubernetes /'
}

ex_log "Waiting for kagent's GC to delete $AGENT's Substrate objects and the worker pod (up to ${EX_TIMEOUT}s)"
deadline=$((SECONDS + EX_TIMEOUT))
while [[ -n "$(ex_extra_leftovers)" ]] && (( SECONDS < deadline )); do sleep 10; done
ex_leftovers
