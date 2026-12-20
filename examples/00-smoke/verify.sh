#!/usr/bin/env bash
# Verify example 00-smoke: the ConfigMap arrived through Argo CD (positive), and
# the examples AppProject refuses what it must (negative).
set -euo pipefail
LIB="$(cd "$(dirname "$0")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"

ex_init "$(dirname "$0")"
ex_guard

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}

app_synced() {
  [[ "$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" \
    -o jsonpath='{.spec.project} {.status.sync.status} {.status.health.status}')" == "$EX_ARGOCD_PROJECT Synced Healthy" ]]
}
configmap_delivered() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get configmap smoke -o jsonpath='{.data.message}')" == "hello from archistrate-workloads" ]]
}
# Argo CD 3 tracks resources by annotation: <app>:<group>/<kind>:<namespace>/<name>.
configmap_tracked() {
  [[ "$(kubectl -n "$EX_NAMESPACE" get configmap smoke -o jsonpath='{.metadata.annotations.argocd\.argoproj\.io/tracking-id}')" \
     == "$EX_APP:/ConfigMap:$EX_NAMESPACE/smoke" ]]
}
nothing_forbidden_created() {
  ! kubectl get clusterrole ex-00-smoke-forbidden >/dev/null 2>&1 \
    && ! kubectl -n "$EX_NAMESPACE" get role ex-00-smoke-forbidden >/dev/null 2>&1
}

ex_log "Positive checks"
check "Application $EX_APP is Synced/Healthy in project $EX_ARGOCD_PROJECT" app_synced
check "ConfigMap $EX_NAMESPACE/smoke has the message from Git" configmap_delivered
check "ConfigMap is tracked by $EX_APP" configmap_tracked

ex_log "Negative checks (the examples AppProject must refuse these)"
check "destination outside ex-* is refused" \
  ex_app_expect_refused "$EX_APP-neg-dest" "examples/$EX_NAME/manifests" default 'allowed destinations|not permitted'
check "cluster-scoped kind (ClusterRole) is refused" \
  ex_app_expect_refused "$EX_APP-neg-cluster" "examples/$EX_NAME/negative/cluster-scoped" "$EX_NAMESPACE" 'ClusterRole.*not permitted'
check "namespaced kind outside the whitelist (Role) is refused" \
  ex_app_expect_refused "$EX_APP-neg-kind" "examples/$EX_NAME/negative/namespaced" "$EX_NAMESPACE" 'Role.*not permitted'
check "no forbidden object was created" nothing_forbidden_created

if (( failures )); then ex_die "$failures check(s) failed."; fi
ex_log "All checks passed."
