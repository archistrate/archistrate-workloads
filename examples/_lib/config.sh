# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Shared settings and helpers for every example. Sourced by the other _lib
# files; every setting can be overridden from the environment.
#
#   EX_LABEL_DOMAIN       label domain; every example object carries
#                         <domain>/name=<NN-name>   (examples.platform.archistrate.dev)
#   EX_ALLOWED_CONTEXTS   kube contexts examples may touch, space separated
#                         (kind-archistrate)
#   EX_REPO_URL           the Git URL Argo CD syncs from
#   EX_REVISION           branch/tag/SHA to sync (default: see ex_revision)
#   EX_ARGOCD_NAMESPACE   argocd
#   EX_ARGOCD_PROJECT     AppProject for examples (examples)
#   EX_TIMEOUT            seconds to wait for sync/deletion (300)
#   ARCHISTRATE_PLATFORM_DIR  platform clone, for its helper scripts
#                         (../archistrate-platform next to this repo)
# ---------------------------------------------------------------------------

[[ -n "${_EX_CONFIG_LOADED:-}" ]] && return 0
_EX_CONFIG_LOADED=1

EX_LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EX_REPO_ROOT="$(cd "$EX_LIB_DIR/../.." && pwd)"

: "${EX_LABEL_DOMAIN:=examples.platform.archistrate.dev}"
EX_NAME_LABEL="$EX_LABEL_DOMAIN/name"
: "${EX_ALLOWED_CONTEXTS:=kind-archistrate}"
: "${EX_REPO_URL:=https://github.com/archistrate/archistrate-workloads.git}"
: "${EX_REVISION:=}"
: "${EX_ARGOCD_NAMESPACE:=argocd}"
: "${EX_ARGOCD_PROJECT:=examples}"
: "${EX_DESTINATION_SERVER:=https://kubernetes.default.svc}"
: "${EX_TIMEOUT:=300}"
: "${ARCHISTRATE_PLATFORM_DIR:=$EX_REPO_ROOT/../archistrate-platform}"

ex_log()  { printf '==> %s\n' "$*" >&2; }
ex_ok()   { printf '  ok   %s\n' "$*" >&2; }
ex_warn() { printf 'Warning: %s\n' "$*" >&2; }
ex_die()  { printf 'Error: %s\n' "$*" >&2; exit 1; }

ex_require() {
  local cmd
  for cmd in "$@"; do
    command -v "$cmd" >/dev/null 2>&1 || ex_die "'$cmd' is required but not installed."
  done
}

# ex_init <example-dir>: sets EX_NAME (NN-name), EX_NAMESPACE and EX_APP (ex-NN-name).
ex_init() {
  EX_DIR="$(cd "$1" && pwd)"
  EX_NAME="$(basename "$EX_DIR")"
  [[ "$EX_NAME" =~ ^[0-9]{2}-[a-z0-9-]+$ ]] || ex_die "example folder '$EX_NAME' must be named <NN>-<name>."
  EX_NAMESPACE="ex-$EX_NAME"
  EX_APP="ex-$EX_NAME"
  EX_SELECTOR="$EX_NAME_LABEL=$EX_NAME"
  export EX_DIR EX_NAME EX_NAMESPACE EX_APP EX_SELECTOR
}

# ex_platform_script <relative path>: absolute path of a platform helper script.
ex_platform_script() {
  local path="$ARCHISTRATE_PLATFORM_DIR/$1"
  [[ -x "$path" ]] || ex_die "platform script not found: $path (clone archistrate-platform next to this repo or set ARCHISTRATE_PLATFORM_DIR)."
  printf '%s\n' "$path"
}
