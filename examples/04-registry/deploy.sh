#!/usr/bin/env bash
# Deploy example 04-registry: publish the MCP server and the agent of
# 02-mcp-actor-jwt to Agent Registry, as you (device-flow sign-in, group
# agentregistry-admins), then let Argo CD sync an agent that discovers them into
# the platform-owned agent namespace, and create a throwaway Keycloak user to
# call it. Example 02 doesn't have to be deployed. Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
registry_route_granted \
  || ex_die "Agent Registry's actor route doesn't admit atespace $EX_NAMESPACE. The platform lists it in policy agentregistry/agentregistry-mcp-actors (agentregistry README §7)."
ex_repo_credential

# First, while you're watching: the sign-in prompt expires after 10 minutes and the token after 5.
ex_log "Publishing to $EX_REGISTRY_URL"
ex_registry_apply "$ENTRIES"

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
