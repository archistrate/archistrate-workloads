# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by deploy.sh, verify.sh, teardown.sh and probe.sh
# Shared by deploy.sh, verify.sh and teardown.sh of example 02-mcp-actor-jwt.
LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"
# shellcheck source=../_lib/keycloak.sh
source "$LIB/keycloak.sh"
# shellcheck source=../_lib/kagent.sh
source "$LIB/kagent.sh"
# shellcheck source=../_lib/substrate.sh
source "$LIB/substrate.sh"
# shellcheck source=../_lib/leftovers.sh
source "$LIB/leftovers.sh"

ex_init "$(dirname "${BASH_SOURCE[0]}")"

AGENT="notes-agent"
AGENT_REF="$EX_NAMESPACE/$AGENT"
SERVER="notes-mcp"
# The route's audience (manifests/gateway.yaml = manifests/agent.yaml actorJwt).
AUDIENCE="ex-02-notes"
GATEWAY_HOST="agentgateway.agentgateway.svc.cluster.local"
GATEWAY_URL="http://$GATEWAY_HOST:8080/mcp/actors/ex-02-notes"
SERVER_URL="http://$SERVER.$EX_NAMESPACE.svc.cluster.local:8080/mcp"
# curl 8.24.0 (amd64 + arm64): the probe actors and the plain probe pod.
CURL_IMAGE="docker.io/curlimages/curl@sha256:7e4453d5b75226300a567e6b7b865d8c0da503d1550bbf5cd57849d69c8d9d4c"

# The throwaway Keycloak user (group kagent-users only) and the Secret, in the
# example namespace, that holds its random password. Not synced by Argo CD:
# deploy.sh creates both, teardown.sh deletes both.
EX_USER="$EX_APP"
EX_USER_GROUPS=(kagent-users)
EX_USER_SECRET="$AGENT-user"

# user_password: the stored password, empty if the Secret is absent.
user_password() {
  local encoded
  encoded="$(kubectl -n "$EX_NAMESPACE" get secret "$EX_USER_SECRET" -o jsonpath='{.data.password}' 2>/dev/null || true)"
  [[ -z "$encoded" ]] || base64 -d <<<"$encoded"
}

new_password() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }

store_password() {
  kubectl -n "$EX_NAMESPACE" create secret generic "$EX_USER_SECRET" \
    --from-literal=username="$EX_USER" --from-literal=password="$1" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml \
    | kubectl apply -f - >/dev/null
}

# agent_objects [template-uid...]: the Agent's Substrate objects in its atespace
# (one "<kind> <atespace>/<name>" line each).
agent_objects() { ex_ate_agent_objects "$EX_NAMESPACE" "$AGENT" "$@"; }

# shellcheck source=probe.sh
source "$EX_DIR/probe.sh"
