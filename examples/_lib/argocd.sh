# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Argo CD helpers: the workloads repo credential, the example's Application
# (create / wait / delete) and its admin-applied prereqs.
#
# Every example gets ONE Application, ex-<NN-name>, in AppProject `examples`
# (platform: environments/kind/bootstrap/values.yaml additionalProjects).
# It syncs examples/<NN-name>/manifests/ into namespace ex-<NN-name> and carries
# the resources finalizer, so deleting it cascades to everything it synced.
#
# Repo credential: none for a public repo. A private EX_REPO_URL (a fork) needs
# the Secret repo-<name> in argocd, shared by all examples and kept on teardown.
# Its token comes from ARGOCD_WORKLOADS_REPO_TOKEN, else the existing Secret,
# else ARGOCD_REPO_TOKEN (fine-grained, read-only Contents on that repo).
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

_ex_git_can_read() {
  local user="$1" token="$2" basic
  basic="$(printf '%s:%s' "$user" "$token" | base64 | tr -d '\n')"
  GIT_TERMINAL_PROMPT=0 git -c credential.helper= -c "http.extraHeader=Authorization: Basic $basic" \
    ls-remote "$EX_REPO_URL" HEAD >/dev/null 2>&1
}

# Ignores the user's own Git config, which could sign in or rewrite the URL to SSH.
_ex_git_is_public() {
  GIT_TERMINAL_PROMPT=0 GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 \
    git ls-remote "$EX_REPO_URL" HEAD >/dev/null 2>&1 </dev/null
}

ex_repo_credential() {
  ex_require git
  if _ex_git_is_public; then
    ex_ok "$EX_REPO_URL is public: Argo CD needs no credential"
    return 0
  fi

  local secret user token="" source=""
  secret="repo-$(basename "${EX_REPO_URL%.git}")"
  user="${ARGOCD_REPO_USER:-git}"
  if [[ -n "${ARGOCD_WORKLOADS_REPO_TOKEN:-}" ]]; then
    token="$ARGOCD_WORKLOADS_REPO_TOKEN"; source="ARGOCD_WORKLOADS_REPO_TOKEN"
  elif kubectl -n "$EX_ARGOCD_NAMESPACE" get secret "$secret" >/dev/null 2>&1; then
    ex_ok "Argo CD repo credential '$secret' exists"
    return 0
  elif [[ -n "${ARGOCD_REPO_TOKEN:-}" ]]; then
    token="$ARGOCD_REPO_TOKEN"; source="ARGOCD_REPO_TOKEN"
  else
    ex_die "Argo CD cannot read the private $EX_REPO_URL. Export ARGOCD_WORKLOADS_REPO_TOKEN (fine-grained, read-only Contents on that repo)."
  fi

  ex_require base64
  _ex_git_can_read "$user" "$token" \
    || ex_die "$source cannot read $EX_REPO_URL. Give the fine-grained token read access to it, or export ARGOCD_WORKLOADS_REPO_TOKEN."

  kubectl -n "$EX_ARGOCD_NAMESPACE" create secret generic "$secret" \
    --from-literal=type=git \
    --from-literal=url="$EX_REPO_URL" \
    --from-literal=username="$user" \
    --from-literal=password="$token" \
    --dry-run=client -o yaml \
    | kubectl label --local -f - argocd.argoproj.io/secret-type=repository \
        app.kubernetes.io/part-of=archistrate-workloads-examples -o yaml \
    | kubectl apply -f - >/dev/null
  ex_ok "Argo CD repo credential '$secret' applied (from $source)"
}

# ex_revision: EX_REVISION, else the current branch if it exists on origin, else main.
# Argo CD deploys what is pushed, so warn when the local checkout differs from it.
ex_revision() {
  if [[ -n "$EX_REVISION" ]]; then printf '%s\n' "$EX_REVISION"; return 0; fi
  local branch remote_sha
  branch="$(git -C "$EX_REPO_ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
  if [[ -n "$branch" && "$branch" != "HEAD" ]] \
     && remote_sha="$(GIT_TERMINAL_PROMPT=0 git -C "$EX_REPO_ROOT" ls-remote --exit-code --heads origin "$branch" 2>/dev/null | awk '{print $1}')" \
     && [[ -n "$remote_sha" ]]; then
    [[ "$remote_sha" == "$(git -C "$EX_REPO_ROOT" rev-parse HEAD)" ]] \
      || ex_warn "local HEAD differs from origin/$branch; Argo CD deploys origin/$branch (${remote_sha:0:7})."
    printf '%s\n' "$branch"
    return 0
  fi
  [[ -n "$branch" && "$branch" != "main" ]] && ex_warn "branch '$branch' is not on origin; Argo CD deploys main."
  printf 'main\n'
}

# ex_resolve_revision: resolve EX_REVISION once, in the calling shell, and the
# commit it points to on origin (EX_REVISION_SHA; empty if it can't be resolved,
# e.g. a SHA not at a ref tip), so ex_app_wait can ignore a stale sync status.
ex_resolve_revision() {
  [[ -n "$EX_REVISION" ]] || EX_REVISION="$(ex_revision)"
  if [[ -z "${EX_REVISION_SHA:-}" ]]; then
    EX_REVISION_SHA="$(GIT_TERMINAL_PROMPT=0 git -C "$EX_REPO_ROOT" ls-remote origin \
      "refs/heads/$EX_REVISION" "refs/tags/$EX_REVISION^{}" "refs/tags/$EX_REVISION" 2>/dev/null | awk 'NR==1{print $1}')"
    if [[ -z "$EX_REVISION_SHA" && "$EX_REVISION" =~ ^[0-9a-f]{40}$ ]]; then EX_REVISION_SHA="$EX_REVISION"; fi
  fi
}

# ex_prereq_apply / ex_prereq_delete: the example's admin-applied prereq/ folder.
ex_prereq_apply() {
  [[ -d "$EX_DIR/prereq" ]] || return 0
  ex_log "Applying prereqs (admin): ${EX_DIR#"$EX_REPO_ROOT"/}/prereq/"
  kubectl apply -R -f "$EX_DIR/prereq/" >/dev/null
}

ex_prereq_delete() {
  [[ -d "$EX_DIR/prereq" ]] || return 0
  ex_log "Deleting prereqs: ${EX_DIR#"$EX_REPO_ROOT"/}/prereq/"
  kubectl delete -R -f "$EX_DIR/prereq/" --ignore-not-found --wait=true --timeout="${EX_TIMEOUT}s" >/dev/null
}

# ex_app_apply: create or update Application ex-<NN-name>, then request a hard refresh.
# EX_APP_COMPONENTS: optional parts to deploy, each a kustomize Component below manifests/.
EX_APP_COMPONENTS=()
ex_app_apply() {
  local components=""
  (( ${#EX_APP_COMPONENTS[@]} == 0 )) \
    || components="$(printf '%s\n' "${EX_APP_COMPONENTS[@]}" | jq -R . | jq -sc '{components: .}')"
  ex_resolve_revision
  ex_log "Applying Argo CD Application $EX_APP (project $EX_ARGOCD_PROJECT, revision $EX_REVISION)"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: $EX_APP
  namespace: $EX_ARGOCD_NAMESPACE
  labels:
    $EX_NAME_LABEL: "$EX_NAME"
  finalizers:
    - resources-finalizer.argocd.argoproj.io/foreground
spec:
  project: $EX_ARGOCD_PROJECT
  source:
    repoURL: $EX_REPO_URL
    targetRevision: $EX_REVISION
    path: examples/$EX_NAME/manifests${components:+
    kustomize: $components}
  destination:
    server: $EX_DESTINATION_SERVER
    namespace: $EX_NAMESPACE
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    retry:
      limit: 5
      backoff:
        duration: 5s
        factor: 2
        maxDuration: 1m
EOF
  kubectl -n "$EX_ARGOCD_NAMESPACE" annotate application "$EX_APP" --overwrite \
    argocd.argoproj.io/refresh=hard >/dev/null
}

# ex_app_wait [timeout]: until the Application is Synced and Healthy at EX_REVISION_SHA.
ex_app_wait() {
  local timeout="${1:-$EX_TIMEOUT}" deadline json sync health phase revision
  ex_resolve_revision
  deadline=$((SECONDS + timeout))
  ex_log "Waiting for $EX_APP to be Synced/Healthy at ${EX_REVISION_SHA:0:7} (up to ${timeout}s)"
  while :; do
    json="$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" -o json 2>/dev/null || echo '{}')"
    sync="$(jq -r '.status.sync.status // "Unknown"' <<<"$json")"
    health="$(jq -r '.status.health.status // "Unknown"' <<<"$json")"
    phase="$(jq -r '.status.operationState.phase // ""' <<<"$json")"
    revision="$(jq -r '.status.sync.revision // ""' <<<"$json")"
    if [[ "$sync" == "Synced" && "$health" == "Healthy" && "$phase" != "Running" \
          && ( -z "${EX_REVISION_SHA:-}" || "$revision" == "$EX_REVISION_SHA" ) ]]; then
      ex_ok "$EX_APP Synced/Healthy at ${revision:0:7}"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      jq -r '"  sync=\(.status.sync.status // "?") health=\(.status.health.status // "?") operation=\(.status.operationState.phase // "-"): \(.status.operationState.message // "")",
             (.status.conditions // [] | .[] | "  condition \(.type): \(.message)"),
             (.status.resources // [] | .[] | select((.health.status // "Healthy") != "Healthy" or .status != "Synced")
               | "  \(.kind)/\(.name): \(.status) \(.health.status // "") \(.health.message // "")")' <<<"$json" >&2
      ex_die "$EX_APP did not become Synced/Healthy within ${timeout}s."
    fi
    sleep 5
  done
}

# ex_app_delete [timeout]: delete the Application; the finalizer cascades to what it synced.
ex_app_delete() {
  local timeout="${1:-$EX_TIMEOUT}"
  if ! kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" >/dev/null 2>&1; then
    ex_ok "Application $EX_APP already absent"
    return 0
  fi
  ex_log "Deleting Application $EX_APP (cascade, up to ${timeout}s)"
  kubectl -n "$EX_ARGOCD_NAMESPACE" delete application "$EX_APP" --wait=true --timeout="${timeout}s" >/dev/null \
    || ex_die "Application $EX_APP was not deleted within ${timeout}s (check its finalizer and the examples AppProject)."
  ex_ok "Application $EX_APP deleted"
}

# ex_app_expect_refused <app> <repo path> <namespace> <regex>: negative check of
# the examples AppProject. Creates a throwaway Application (no finalizer) that
# the project must refuse, passes if Argo CD reports a message matching
# <regex> within 90 s, and always deletes it again.
ex_app_expect_refused() {
  local app="$1" path="$2" namespace="$3" pattern="$4" deadline json messages found=""
  ex_resolve_revision
  kubectl apply -f - >/dev/null <<EOF
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: $app
  namespace: $EX_ARGOCD_NAMESPACE
  labels:
    $EX_NAME_LABEL: "$EX_NAME"
spec:
  project: $EX_ARGOCD_PROJECT
  source:
    repoURL: $EX_REPO_URL
    targetRevision: $EX_REVISION
    path: $path
  destination:
    server: $EX_DESTINATION_SERVER
    namespace: $namespace
  syncPolicy:
    automated: {}
EOF
  deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    json="$(kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$app" -o json 2>/dev/null || echo '{}')"
    messages="$(jq -r '(.status.conditions // [] | .[].message),
                       (.status.operationState.message // empty),
                       (.status.operationState.syncResult.resources // [] | .[].message // empty)' <<<"$json")"
    found="$(grep -E -m1 "$pattern" <<<"$messages" || true)"
    [[ -n "$found" ]] && break
    sleep 3
  done
  kubectl -n "$EX_ARGOCD_NAMESPACE" delete application "$app" --ignore-not-found --wait=true --timeout=60s >/dev/null
  if [[ -z "$found" ]]; then
    printf '    no message matching /%s/; last: %s\n' "$pattern" "$(tr '\n' ' ' <<<"$messages")" >&2
    return 1
  fi
  printf '    argo cd: %s\n' "$found" >&2
}
