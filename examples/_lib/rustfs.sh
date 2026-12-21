# shellcheck shell=bash
# ---------------------------------------------------------------------------
# RustFS helpers for examples (pre-tenancy compromise). The platform's
# grants.txt is additive-only (removing a line deletes nothing), so an example
# that must tear down to zero creates and deletes its bucket and policies
# itself, with the root keys, through a one-shot `rc` pod in `rustfs` labelled
# app=rustfs-iam (the label the RustFS NetworkPolicy admits; platforms/rustfs
# README "Operations"). The network allow-list and the web-identity opt-in of
# the example's ServiceAccounts are platform grants (platform ADR 0010).
#
#   ex_rustfs_apply <bucket> <grant...>    create the bucket and one policy per
#                                          grant "<sa> <prefixes|*>:<rw|ro> [...]",
#                                          named system:serviceaccount:<ns>:<sa>
#                                          (the web-identity token's `sub`)
#   ex_rustfs_delete <bucket> <sa...>      remove the bucket (with its objects) and policies
#   ex_rustfs_leftovers <bucket> <sa...>   one line per bucket or policy still present
#   ex_rustfs_ls <bucket> <prefix>         the objects under <prefix>, one per line (as root)
#
#   EX_RUSTFS_NAMESPACE  rustfs    EX_RUSTFS_IMAGE  ghcr.io/archistrate/images/rc:v0.1.38
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_RUSTFS_NAMESPACE:=rustfs}"
: "${EX_RUSTFS_IMAGE:=ghcr.io/archistrate/images/rc:v0.1.38}"
: "${EX_RUSTFS_ENDPOINT:=https://rustfs-svc.rustfs.svc.cluster.local:9000}"

# _ex_rustfs_run <script>: run <script> (sh) in an rc pod with alias `root`; prints its log.
_ex_rustfs_run() {
  local script="$1" pod phase deadline indented
  indented="          ${script//$'\n'/$'\n'          }"
  pod="ex-$EX_NAME-rc-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: $EX_RUSTFS_NAMESPACE
  labels:
    app: rustfs-iam
    $EX_NAME_LABEL: "$EX_NAME"
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 100
    runAsGroup: 101
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: rc
      image: $EX_RUSTFS_IMAGE
      command: ["/bin/sh", "-c"]
      args:
        - |
          set -eu
          rc alias set root "$EX_RUSTFS_ENDPOINT" "\$RUSTFS_ACCESS_KEY" "\$RUSTFS_SECRET_KEY" --ca-bundle /ca/ca.crt >/dev/null
$indented
      env:
        - {name: HOME, value: /tmp}
        - {name: RUSTFS_ACCESS_KEY, valueFrom: {secretKeyRef: {name: rustfs-root-credentials, key: RUSTFS_ACCESS_KEY}}}
        - {name: RUSTFS_SECRET_KEY, valueFrom: {secretKeyRef: {name: rustfs-root-credentials, key: RUSTFS_SECRET_KEY}}}
      resources:
        requests: {cpu: 10m, memory: 32Mi}
        limits: {cpu: 500m, memory: 128Mi}
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: tmp, mountPath: /tmp}
        - {name: ca, mountPath: /ca, readOnly: true}
  volumes:
    - {name: tmp, emptyDir: {}}
    - {name: ca, configMap: {name: platform-ca-bundle}}
EOF
  deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    phase="$(kubectl -n "$EX_RUSTFS_NAMESPACE" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
    sleep 2
  done
  kubectl -n "$EX_RUSTFS_NAMESPACE" logs "$pod" 2>/dev/null || true
  kubectl -n "$EX_RUSTFS_NAMESPACE" delete pod "$pod" --wait=true --timeout=60s >/dev/null 2>&1 || true
  [[ "$phase" == Succeeded ]]
}

# _ex_rustfs_policy <bucket> <prefixes|*>:<rw|ro> ...: the policy JSON (grants.txt semantics).
_ex_rustfs_policy() {
  local bucket="$1" grant prefixes access list=() objects=() conds=() p; shift
  for grant in "$@"; do
    prefixes="${grant%:*}"; access="${grant##*:}"
    local actions='"s3:GetObject"'
    [[ "$access" == rw ]] && actions+=', "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"'
    if [[ "$prefixes" == "*" ]]; then
      list+=("{\"Effect\": \"Allow\", \"Action\": [\"s3:ListBucket\", \"s3:GetBucketLocation\", \"s3:ListBucketMultipartUploads\"], \"Resource\": [\"arn:aws:s3:::$bucket\"]}")
      objects+=("{\"Effect\": \"Allow\", \"Action\": [$actions], \"Resource\": [\"arn:aws:s3:::$bucket/*\"]}")
    else
      local res=()
      for p in ${prefixes//,/ }; do
        conds+=("\"${p%/}\"" "\"$p*\"")
        res+=("\"arn:aws:s3:::$bucket/$p*\"")
      done
      objects+=("{\"Effect\": \"Allow\", \"Action\": [$actions], \"Resource\": [$(IFS=,; echo "${res[*]}")]}")
    fi
  done
  if (( ${#conds[@]} )); then
    list+=("{\"Effect\": \"Allow\", \"Action\": [\"s3:GetBucketLocation\"], \"Resource\": [\"arn:aws:s3:::$bucket\"]}")
    list+=("{\"Effect\": \"Allow\", \"Action\": [\"s3:ListBucket\", \"s3:ListBucketMultipartUploads\"], \"Resource\": [\"arn:aws:s3:::$bucket\"], \"Condition\": {\"StringLike\": {\"s3:prefix\": [$(IFS=,; echo "${conds[*]}")]}}}")
  fi
  printf '{"Version": "2012-10-17", "Statement": [%s]}\n' "$(IFS=,; echo "${list[*]},${objects[*]}")" | jq -c .
}

_ex_rustfs_policy_name() { printf 'system:serviceaccount:%s:%s' "$EX_NAMESPACE" "$1"; }

ex_rustfs_apply() {
  local bucket="$1" grant sa rest script json; shift
  script="rc bucket list root/ --json | grep -q '\"$bucket\"' || rc bucket create root/$bucket"$'\n'
  for grant in "$@"; do
    read -r sa rest <<<"$grant"
    # shellcheck disable=SC2086 # one word per grant
    json="$(_ex_rustfs_policy "$bucket" $rest)" || ex_die "bad RustFS grant: $grant"
    script+="printf '%s' '$json' > /tmp/policy.json"$'\n'
    script+="rc admin policy create root '$(_ex_rustfs_policy_name "$sa")' /tmp/policy.json >/dev/null"$'\n'
    script+="echo policy $(_ex_rustfs_policy_name "$sa")"$'\n'
  done
  _ex_rustfs_run "$script" | sed 's/^/    rustfs: /' >&2 || ex_die "RustFS bucket/policies for $bucket failed (rc pod output above)."
  ex_ok "RustFS bucket $bucket and $# polic$( (( $# == 1 )) && echo y || echo ies)"
}

ex_rustfs_delete() {
  local bucket="$1" sa script; shift
  # One summary line instead of one line per object deleted.
  script="if rc bucket list root/ --json | grep -q '\"$bucket\"'; then rc bucket remove --force --dangerous --yes root/$bucket >/tmp/rm.log; echo \"\$(grep -c '^deleted root/' /tmp/rm.log || true) objects deleted\"; grep -v '^deleted root/' /tmp/rm.log || true; fi"$'\n'
  for sa in "$@"; do
    script+="rc admin policy info root '$(_ex_rustfs_policy_name "$sa")' >/dev/null 2>&1 && rc admin policy rm root '$(_ex_rustfs_policy_name "$sa")' || true"$'\n'
  done
  _ex_rustfs_run "$script" | sed 's/^/    rustfs: /' >&2 || ex_die "deleting RustFS bucket $bucket failed (rc pod output above)."
  ex_ok "RustFS bucket $bucket and policies deleted"
}

ex_rustfs_leftovers() {
  local bucket="$1" sa script; shift
  script="rc bucket list root/ --json | grep -q '\"$bucket\"' && echo 'rustfs bucket $bucket' || true"$'\n'
  for sa in "$@"; do
    script+="rc admin policy info root '$(_ex_rustfs_policy_name "$sa")' >/dev/null 2>&1 && echo 'rustfs policy $(_ex_rustfs_policy_name "$sa")' || true"$'\n'
  done
  _ex_rustfs_run "$script" || echo "rustfs: leftover query failed"
}

ex_rustfs_ls() {
  _ex_rustfs_run "rc ls --recursive root/$1/$2"
}
