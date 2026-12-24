#!/usr/bin/env bash
# Deploy example 05-edge-exposure: the outside users' Keycloak client, then Argo CD
# syncs the MCP server, the Agent and their edge routes and policies into the
# platform-owned agent namespace, then the realm role, its group and two throwaway
# Keycloak users are created. Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
kubectl -n kagent-system get httproutes.gateway.networking.k8s.io "edge-agent-$EX_APP" >/dev/null 2>&1 \
  || ex_die "the platform's route to $AGENT_REF is missing (archistrate-platform kagent/manifests/edge-agents.yaml)."
ex_repo_credential
ex_prereq_apply
ex_app_apply
# The Agent is Healthy only once its golden snapshot exists (a few minutes on first sync).
ex_app_wait 600

ex_log "The client that outside users sign in with"
ex_kc_login
ex_kc_client_wait "$CLIENT"
ex_kc_client_device_flow "$CLIENT"
ex_kc_client_audience "$CLIENT" "$AUDIENCE"

ex_log "The realm role the edge requires, and two throwaway users"
ex_kc_role_ensure "$ROLE" "Example $EX_NAME: may use the MCP server and the agent from outside."
ex_kc_role_to_token "$ROLE"
ex_kc_group_ensure "$GROUP" "$ROLE"
users_ensure "${USERS[@]}"
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
