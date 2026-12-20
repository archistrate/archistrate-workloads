#!/usr/bin/env bash
# Deploy example 00-smoke: one ConfigMap synced by Argo CD. Idempotent.
set -euo pipefail
LIB="$(cd "$(dirname "$0")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"

ex_init "$(dirname "$0")"
ex_guard
ex_repo_credential
ex_prereq_apply
ex_app_apply
ex_app_wait
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
