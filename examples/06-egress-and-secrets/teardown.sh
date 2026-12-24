#!/usr/bin/env bash
# Tear down example 06-egress-and-secrets and prove nothing is left. Idempotent.
#
# Order matters (platform ADR 0008 decision 4): a kagent session pins its
# Agent's Substrate actor template and golden tag and keeps a suspended actor,
# and only its creator can delete it. So: the user's sessions first, then the
# Application (Agent, runtime, EgressPolicy), then the user and the token. kagent's
# runtime-revision GC (1-minute sweep) then deletes the template and tag. Probe
# objects of an interrupted verify.sh go first: the actors run on this WorkerPool.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_kc_login
ex_ate_login
# Tags reference their template by uid: remember the uids before the GC
# deletes the templates, so an orphaned tag still counts as a leftover.
mapfile -t TEMPLATE_UIDS < <(ex_ate_template_uids "$EX_NAMESPACE" "$AGENT")

probe_cleanup || ex_die "could not delete the probe objects of an interrupted verify.sh."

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
# The site can't revoke a token; this one expires within a week and opens an invented profile.
kubectl -n "$EX_NAMESPACE" delete secret "$EX_USER_SECRET" "$SITE_SECRET" --ignore-not-found >/dev/null
ex_ok "Secrets $EX_USER_SECRET and $SITE_SECRET deleted"

# Out-of-cluster state for ex_leftovers: the user, the Agent's Substrate
# objects, probes, and pods (the worker pod carries no example label). The platform owns
# the namespace and its (then empty) atespace.
ex_extra_leftovers() {
  [[ -z "$(ex_kc_user_id "$EX_USER")" ]] || echo "keycloak user $EX_USER"
  agent_objects "${TEMPLATE_UIDS[@]}" || echo "substrate atespace $EX_NAMESPACE: query failed"
  probe_leftovers
  kubectl -n "$EX_NAMESPACE" get pods -o name | sed 's/^/kubernetes /'
}

ex_log "Waiting for kagent's GC to delete $AGENT's Substrate objects and the worker pod (up to ${EX_TIMEOUT}s)"
deadline=$((SECONDS + EX_TIMEOUT))
while [[ -n "$(ex_extra_leftovers)" ]] && (( SECONDS < deadline )); do sleep 10; done
ex_leftovers
