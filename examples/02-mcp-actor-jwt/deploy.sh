#!/usr/bin/env bash
# Deploy example 02-mcp-actor-jwt: Argo CD syncs the MCP server, its agentgateway
# route and policies, and the Agent into the platform-owned agent namespace,
# then a throwaway Keycloak user is created to call the agent. Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
kubectl -n "$EX_NAMESPACE" get configmap substrate-ca-bundle >/dev/null 2>&1 \
  || ex_die "ConfigMap $EX_NAMESPACE/substrate-ca-bundle is missing. The platform labels the namespace platform.archistrate.dev/substrate-trust-bundle=true (kagent tier prereq/namespaces.yaml) so trust-manager copies it."
ex_repo_credential
ex_prereq_apply
ex_app_apply
# The Agent is Healthy only once its golden snapshot exists (a few minutes on first sync).
ex_app_wait 600

ex_log "Throwaway Keycloak user $EX_USER (groups: ${EX_USER_GROUPS[*]})"
ex_kc_login
password="$(user_password)"
if [[ -z "$password" ]]; then
  password="$(new_password)"
  store_password "$password"
  ex_ok "random password stored in Secret $EX_NAMESPACE/$EX_USER_SECRET"
fi
ex_kc_user_ensure "$EX_USER" "$password" "${EX_USER_GROUPS[@]}"
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
