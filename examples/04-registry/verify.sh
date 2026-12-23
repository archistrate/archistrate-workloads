#!/usr/bin/env bash
# Verify example 04-registry. Positive: the entries are published, and an agent
# that knows nothing about them finds them through the read-only registry MCP
# server, as itself. Negative: a reader can't publish, an actor can't publish,
# and other atespaces, callers without a token and direct calls are refused.
# Needs no publisher sign-in. Each run starts one new session; teardown.sh
# deletes them all.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
password="$(user_password)"
[[ -n "$password" ]] || ex_die "Secret $EX_NAMESPACE/$EX_USER_SECRET not found: run $(dirname "$0")/deploy.sh first."
ex_ate_login

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
# An interrupted run must not leave probe objects behind.
trap 'probes_delete; exit 130' INT TERM

# shellcheck source=checks.sh
source "$EX_DIR/checks.sh"

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
tracked() { # <kind> <resource> <name>
  [[ "$(kubectl -n "$EX_NAMESPACE" get "$2" "$3" -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:api.kagent.dev/$1:$EX_NAMESPACE/$3" ]]
}
all_tracked() {
  tracked RemoteMCPServer remotemcpservers.api.kagent.dev registry && tracked Agent agents.api.kagent.dev "$AGENT"
}

ex_log "Argo CD"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "the Agent and its MCP server are tracked by $EX_APP" all_tracked

registry_checks

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
