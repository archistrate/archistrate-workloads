#!/usr/bin/env bash
# Deploy example 03-per-user-tools: Argo CD syncs the MCP server, its agentgateway
# route and policies, and the Agent into the platform-owned agent namespace, then
# the realm roles and groups and two throwaway Keycloak users are created. Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
ex_repo_credential
ex_prereq_apply
ex_app_apply
# The Agent is Healthy only once its golden snapshot exists (a few minutes on first sync).
ex_app_wait 600

ex_log "Realm roles, one per capability, and the groups that grant them"
ex_kc_login
ex_kc_role_ensure "$READER_ROLE" "Example $EX_NAME: may read the team notebook."
ex_kc_role_ensure "$WRITER_ROLE" "Example $EX_NAME: may read and write the team notebook."
ex_kc_role_to_token "$READER_ROLE"
ex_kc_role_to_token "$WRITER_ROLE"
ex_kc_group_ensure "$READERS" "$READER_ROLE"
ex_kc_group_ensure "$WRITERS" "$WRITER_ROLE"

ex_log "Throwaway Keycloak users"
users_ensure "${USERS[@]}"
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
