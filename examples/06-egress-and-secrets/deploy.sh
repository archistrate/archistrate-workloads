#!/usr/bin/env bash
# Deploy example 06-egress-and-secrets: get a throwaway token from the outside site
# and store it in a Secret, let Argo CD sync the EgressPolicy and the Agent into the
# platform-owned agent namespace, then create a throwaway Keycloak user to call the
# agent. Idempotent; a token with less than a day left is replaced.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
[[ "$(kubectl auth can-i get "secrets/$SITE_SECRET" -n "$EX_NAMESPACE" \
  --as system:serviceaccount:ate-system:k8s-credential-provider 2>/dev/null)" == yes ]] \
  || ex_die "Substrate's credential provider may not read Secret $EX_NAMESPACE/$SITE_SECRET. The platform grants it (kagent README §3: Role k8s-credential-provider-secret-reader)."
ex_repo_credential
ex_prereq_apply

# Before the Application: kagent grants nothing from an EgressPolicy whose Secret is missing.
ex_log "Throwaway credential for $SITE_URL"
site_token_ensure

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
