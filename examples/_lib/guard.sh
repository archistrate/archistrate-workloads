# shellcheck shell=bash
# ---------------------------------------------------------------------------
# ex_guard: refuse to run unless kubectl targets an allow-listed kind cluster.
#
# Two checks, both required:
#   1. the current context is in EX_ALLOWED_CONTEXTS (respects KUBECONFIG,
#      e.g. ~/.kube/config-remote);
#   2. every node's providerID starts with kind:// (a renamed EKS context
#      can't pass).
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

ex_guard() {
  ex_require kubectl jq

  local ctx allowed ok=0
  ctx="$(kubectl config current-context 2>/dev/null)" || ex_die "no current kube context (KUBECONFIG=${KUBECONFIG:-~/.kube/config})."
  for allowed in $EX_ALLOWED_CONTEXTS; do
    [[ "$ctx" == "$allowed" ]] && ok=1
  done
  (( ok )) || ex_die "kube context '$ctx' is not in EX_ALLOWED_CONTEXTS ($EX_ALLOWED_CONTEXTS). Examples run on kind only."

  local providers
  providers="$(kubectl get nodes -o json | jq -r '.items[].spec.providerID // ""')" \
    || ex_die "cannot list nodes in context '$ctx'."
  [[ -n "$providers" ]] || ex_die "context '$ctx' has no nodes."
  if grep -qv '^kind://' <<<"$providers"; then
    ex_die "context '$ctx' is not a kind cluster (node providerIDs: $(tr '\n' ' ' <<<"$providers"))."
  fi

  ex_log "Target: kind context '$ctx' (KUBECONFIG=${KUBECONFIG:-~/.kube/config})"
}
