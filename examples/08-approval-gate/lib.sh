# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by deploy.sh, verify.sh, teardown.sh, checks.sh and probe.sh
# Shared by deploy.sh, verify.sh and teardown.sh of example 08-approval-gate.
LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"
# shellcheck source=../_lib/keycloak.sh
source "$LIB/keycloak.sh"
# shellcheck source=../_lib/oidc.sh
source "$LIB/oidc.sh"
# shellcheck source=../_lib/kagent.sh
source "$LIB/kagent.sh"
# shellcheck source=../_lib/substrate.sh
source "$LIB/substrate.sh"
# shellcheck source=../_lib/leftovers.sh
source "$LIB/leftovers.sh"

ex_init "$(dirname "${BASH_SOURCE[0]}")"

AGENT="notice-agent"
AGENT_REF="$EX_NAMESPACE/$AGENT"
SERVER="approval-mcp"
TEMPLATE="publish-notice"
# The parameter with the decision: the label of the field in the UI (manifests/gate/workflow-template.yaml).
DECISION="approve-or-reject"
# Where the workflows, the tool server and ntfy run. kagent doesn't watch it.
GATE_NAMESPACE="$EX_NAMESPACE-workflows"
# The route's audience (manifests/gate/gateway.yaml = manifests/agent/agent.yaml actorJwt).
AUDIENCE="ex-08-approvals"
GATEWAY_HOST="agentgateway.agentgateway.svc.cluster.local"
GATEWAY_URL="http://$GATEWAY_HOST:8080/mcp/actors/ex-08-approvals"
SERVER_URL="http://$SERVER.$GATE_NAMESPACE.svc.cluster.local:8080/mcp"
# The Argo Workflows UI and API, with its base path.
: "${ARGO_UI:=https://workflows.argo.kind.archistrate.dev/argo-workflows}"
# curl 8.24.0 (amd64 + arm64): the probe actors.
CURL_IMAGE="docker.io/curlimages/curl@sha256:7e4453d5b75226300a567e6b7b865d8c0da503d1550bbf5cd57849d69c8d9d4c"

# The realm role that may approve (platform: argo-workflows tier, manifests/approval-gates.yaml)
# and the group that grants it.
APPROVER_ROLE="$EX_APP-approver"
APPROVERS="$EX_APP-approvers"

# Two throwaway Keycloak users: `asker` may talk to the agent, `approver` may approve.
# Neither may do the other's part. Their random passwords are in one Secret in the
# workflows' namespace, because kagent's tools can read Secrets in the agent's.
USERS=(asker approver)
declare -A USER_GROUPS=([asker]="kagent-users" [approver]="$APPROVERS")
USERS_SECRET="gate-users"

username() { printf '%s-%s\n' "$EX_APP-user" "$1"; }

new_password() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }

# secret_value <secret> <key>: empty if there is none.
secret_value() {
  local encoded
  encoded="$(kubectl -n "$GATE_NAMESPACE" get secret "$1" -o jsonpath="{.data.$2}" 2>/dev/null || true)"
  [[ -z "$encoded" ]] || base64 -d <<<"$encoded"
}
user_password() { secret_value "$USERS_SECRET" "$1"; }

# secret_apply <name>: a labelled Secret from key=value lines on stdin.
secret_apply() {
  kubectl -n "$GATE_NAMESPACE" create secret generic "$1" --from-env-file=/dev/stdin --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
}

# users_ensure: both users with their groups, and the Secret. Stored passwords are kept.
users_ensure() {
  local user
  local -A password=()
  for user in "${USERS[@]}"; do
    password[$user]="$(user_password "$user")"
    [[ -n "${password[$user]}" ]] || password[$user]="$(new_password)"
  done
  for user in "${USERS[@]}"; do printf '%s=%s\n' "$user" "${password[$user]}"; done | secret_apply "$USERS_SECRET"
  ex_ok "passwords stored in Secret $GATE_NAMESPACE/$USERS_SECRET"
  for user in "${USERS[@]}"; do
    # shellcheck disable=SC2086  # a list of groups
    ex_kc_user_ensure "$(username "$user")" "${password[$user]}" ${USER_GROUPS[$user]}
  done
}

# ntfy_secrets_ensure: ntfy's two users, one Secret each, so that the notify step gets only
# the publisher's.
ntfy_secrets_ensure() {
  local user password
  for user in publisher reader; do
    password="$(secret_value "ntfy-$user" password)"
    [[ -n "$password" ]] || password="$(new_password)"
    printf 'username=%s\npassword=%s\n' "$user" "$password" | secret_apply "ntfy-$user"
  done
  ex_ok "ntfy users publisher and reader: Secrets in $GATE_NAMESPACE"
}

# approver_role_ensure: the realm role, its way into the token, and its group.
approver_role_ensure() {
  ex_kc_role_ensure "$APPROVER_ROLE" "Example $EX_NAME: may approve or reject an agent's request."
  ex_kc_role_to_token "$APPROVER_ROLE"
  ex_kc_group_ensure "$APPROVERS" "$APPROVER_ROLE"
}

# agent_objects [template-uid...]: the Agent's Substrate objects in its atespace
# (one "<kind> <atespace>/<name>" line each).
agent_objects() { ex_ate_agent_objects "$EX_NAMESPACE" "$AGENT" "$@"; }

# shellcheck source=probe.sh
source "$EX_DIR/probe.sh"
