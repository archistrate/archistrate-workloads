# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by the other scripts
# Shared by deploy.sh, verify.sh, token.sh and teardown.sh of example 05-edge-exposure.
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

SERVER="edge-mcp"
AGENT="edge-agent"
AGENT_REF="$EX_NAMESPACE/$AGENT"
# The public side (manifests/edge.yaml).
EDGE_HOST="ex-05-edge.kind.archistrate.dev"
MCP_URL="https://$EDGE_HOST/mcp"
AGENT_URL="https://$EDGE_HOST/agents/$AGENT_REF"
# What the edge protects, inside the cluster.
SERVER_URL="http://$SERVER.$EX_NAMESPACE.svc.cluster.local:8080/mcp"
CONTROLLER_URL="http://kagent-controller.kagent-system.svc.cluster.local:8083/agents/$AGENT_REF"
# curl 8.24.0 (amd64 + arm64): the plain probe pod.
CURL_IMAGE="docker.io/curlimages/curl@sha256:7e4453d5b75226300a567e6b7b865d8c0da503d1550bbf5cd57849d69c8d9d4c"

# The client outside users sign in with, and the audience of its tokens.
CLIENT="$EX_APP-cli"
AUDIENCE="$EX_APP"
# The realm role the edge requires, and the group that grants it.
ROLE="$EX_APP-user"
GROUP="$EX_APP-users"

# Two throwaway Keycloak users: alice may use the edge and nothing else; bob may use
# every agent in the kagent UI, but not the edge. Their random passwords are in one
# Secret in the example namespace. deploy.sh creates all of this, teardown.sh deletes it.
USERS=(alice bob)
declare -A USER_GROUPS=([alice]="$GROUP" [bob]="kagent-users")
USERS_SECRET="$AGENT-users"

username() { printf '%s-%s\n' "$EX_APP" "$1"; }

# user_password <alice|bob>: the stored password, empty if there is none.
user_password() {
  local encoded
  encoded="$(kubectl -n "$EX_NAMESPACE" get secret "$USERS_SECRET" -o jsonpath="{.data.$1}" 2>/dev/null || true)"
  [[ -z "$encoded" ]] || base64 -d <<<"$encoded"
}

# users_ensure <alice|bob>...: create or update these users, their groups and the
# Secret. Stored passwords are kept; missing ones are new, so name every user that
# exists, or its old password no longer matches the Secret.
users_ensure() {
  local user
  local -A password=()
  for user in "${USERS[@]}"; do
    password[$user]="$(user_password "$user")"
    [[ -n "${password[$user]}" ]] || password[$user]="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
  done
  for user in "${USERS[@]}"; do printf '%s=%s\n' "$user" "${password[$user]}"; done \
    | kubectl -n "$EX_NAMESPACE" create secret generic "$USERS_SECRET" --from-env-file=/dev/stdin --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml \
    | kubectl apply -f - >/dev/null
  ex_ok "passwords stored in Secret $EX_NAMESPACE/$USERS_SECRET"
  for user in "$@"; do
    # shellcheck disable=SC2086  # a list of groups
    ex_kc_user_ensure "$(username "$user")" "${password[$user]}" ${USER_GROUPS[$user]}
  done
}

# agent_objects [template-uid...]: the Agent's Substrate objects in its atespace
# (one "<kind> <atespace>/<name>" line each).
agent_objects() { ex_ate_agent_objects "$EX_NAMESPACE" "$AGENT" "$@"; }
