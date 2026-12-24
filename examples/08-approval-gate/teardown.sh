#!/usr/bin/env bash
# Tear down example 08-approval-gate and prove nothing is left. Idempotent.
#
# Order matters. First the asker's kagent sessions: a session pins its Agent's Substrate
# actor template and golden tag (platform ADR 0008 decision 4), and only its creator can
# delete it. Then the Application, so that nothing submits any more; then the workflows,
# the notices, the users and the role. kagent's runtime-revision GC (1-minute sweep) then
# deletes the template and tag.
#
# Argo's archive keeps the finished workflows, with who decided, for 5 days (the platform's
# archiveTTL). That is the audit trail, so it stays.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_kc_login
ex_ate_login
# Tags reference their template by uid: remember the uids before the GC
# deletes the templates, so an orphaned tag still counts as a leftover.
mapfile -t TEMPLATE_UIDS < <(ex_ate_template_uids "$EX_NAMESPACE" "$AGENT")

probe_cleanup || ex_die "could not delete the probe actors of an interrupted verify.sh."

asker="$(username asker)"
ex_log "Deleting $asker's kagent sessions"
if [[ -n "$(ex_kc_user_id "$asker")" ]]; then
  if [[ -z "$(user_password asker)" ]]; then
    # An interrupted teardown lost the Secret: give the users fresh passwords.
    approver_role_ensure
    users_ensure
  fi
  ex_kagent_sessions "$asker" "$(user_password asker)" delete
else
  ex_ok "Keycloak user $asker absent: no sessions to delete"
fi

ex_app_delete
ex_log "Deleting the workflows and the notices"
kubectl -n "$GATE_NAMESPACE" delete workflows.argoproj.io,workflowtaskresults.argoproj.io --all --wait=true --timeout=120s >/dev/null
kubectl -n "$GATE_NAMESPACE" delete configmaps,secrets -l "$EX_SELECTOR" --wait=true >/dev/null
ex_prereq_delete
for user in "${USERS[@]}"; do ex_kc_user_delete "$(username "$user")"; done
ex_kc_group_delete "$APPROVERS"
ex_kc_role_delete "$APPROVER_ROLE"

# State without the example's label, for ex_leftovers. The platform owns both namespaces,
# the (then empty) atespace, the approver's ServiceAccount and the admission policies.
ex_extra_leftovers() {
  local user
  for user in "${USERS[@]}"; do
    [[ -z "$(ex_kc_user_id "$(username "$user")")" ]] || echo "keycloak user $(username "$user")"
  done
  ex_kc_example_groups
  ex_kc_example_roles
  agent_objects "${TEMPLATE_UIDS[@]}" || echo "substrate atespace $EX_NAMESPACE: query failed"
  probe_leftovers
  kubectl -n "$EX_NAMESPACE" get pods -o name | sed 's/^/kubernetes /'
  kubectl -n "$GATE_NAMESPACE" get pods,workflows.argoproj.io,workflowtaskresults.argoproj.io -o name | sed 's/^/kubernetes /'
}

ex_log "Waiting for kagent's GC to delete $AGENT's Substrate objects and the pods (up to ${EX_TIMEOUT}s)"
deadline=$((SECONDS + EX_TIMEOUT))
while [[ -n "$(ex_extra_leftovers)" ]] && (( SECONDS < deadline )); do sleep 10; done
ex_leftovers
