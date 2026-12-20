# shellcheck shell=bash
# ---------------------------------------------------------------------------
# ex_leftovers: prove teardown is complete. Lists every listable resource type,
# cluster-wide, with the example's label selector
# (examples.platform.archistrate.dev/name=<NN-name>) and fails if anything is
# left. An example with state outside Kubernetes (Keycloak roles, registry
# entries) defines ex_extra_leftovers, which prints one line per leftover.
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

ex_leftovers() {
  local types out errf rc=0 extra=""
  ex_log "Checking for leftovers ($EX_SELECTOR)"
  types="$(kubectl api-resources --verbs=list -o name | paste -sd, -)" \
    || ex_die "cannot list API resources."
  errf="$(mktemp)"
  out="$(kubectl get "$types" --all-namespaces -l "$EX_SELECTOR" --ignore-not-found \
      -o custom-columns='KIND:.kind,NAMESPACE:.metadata.namespace,NAME:.metadata.name' --no-headers 2>"$errf")" || rc=$?
  if (( rc != 0 )); then
    cat "$errf" >&2; rm -f "$errf"
    ex_die "the leftover query failed, so teardown is not proven complete."
  fi
  rm -f "$errf"

  if declare -F ex_extra_leftovers >/dev/null; then
    extra="$(ex_extra_leftovers)"
  fi

  if [[ -n "$out" || -n "$extra" ]]; then
    printf '%s\n%s\n' "$out" "$extra" | sed '/^$/d; s/^/  leftover /' >&2
    ex_die "teardown left objects behind (above)."
  fi
  ex_ok "zero leftovers"
}
