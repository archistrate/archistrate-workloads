#!/usr/bin/env bash
# Deploy example 08-approval-gate: the approver's realm role, two throwaway Keycloak
# users, ntfy's passwords, then an Argo CD Application with the Agent (in the agent
# namespace) and the tool server, the WorkflowTemplate and ntfy (in the workflows'
# namespace). Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
kubectl get namespace "$GATE_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $GATE_NAMESPACE is missing. The platform owns the approval gate (its ADR 0011): the argo-workflows tier creates it (manifests/approval-gates.yaml)."
# Without the policies, the tool server's right to create a workflow would be a right to approve.
for policy in "$EX_APP-submit" "$EX_APP-decide"; do
  kubectl get validatingadmissionpolicybindings.admissionregistration.k8s.io "$policy" >/dev/null 2>&1 \
    || ex_die "admission policy $policy is missing (archistrate-platform, argo-workflows tier, manifests/approval-gates.yaml)."
done
kubectl -n "$GATE_NAMESPACE" get configmap substrate-ca-bundle >/dev/null 2>&1 \
  || ex_die "ConfigMap $GATE_NAMESPACE/substrate-ca-bundle is missing. trust-manager copies it into namespaces labelled platform.archistrate.dev/substrate-trust-bundle=true."
kubectl -n "$EX_ARGOCD_NAMESPACE" get appproject "$EX_ARGOCD_PROJECT" -o json \
  | jq -e 'any(.spec.namespaceResourceWhitelist[]?; .group == "argoproj.io" and .kind == "WorkflowTemplate")' >/dev/null \
  || ex_die "AppProject $EX_ARGOCD_PROJECT doesn't allow WorkflowTemplate yet: re-run the platform's bootstrap (helm upgrade argocd, scripts/bootstrap/deploy-argo-cd.sh)."
ex_repo_credential

ex_log "Who may approve: realm role $APPROVER_ROLE, through group $APPROVERS"
ex_kc_login
approver_role_ensure
ex_log "Throwaway Keycloak users"
users_ensure

ex_prereq_apply
ntfy_secrets_ensure
ex_app_apply
# The Agent is Healthy only once its golden snapshot exists (a few minutes on first sync).
ex_app_wait 600
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
