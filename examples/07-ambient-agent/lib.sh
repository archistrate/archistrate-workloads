# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by deploy.sh, verify.sh, teardown.sh and checks.sh
# Shared by deploy.sh, verify.sh and teardown.sh of example 07-ambient-agent.
LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"
# shellcheck source=../_lib/keycloak.sh
source "$LIB/keycloak.sh"
# shellcheck source=../_lib/kafka.sh
source "$LIB/kafka.sh"
# shellcheck source=../_lib/kagent.sh
source "$LIB/kagent.sh"
# shellcheck source=../_lib/oidc.sh
source "$LIB/oidc.sh"
# shellcheck source=../_lib/substrate.sh
source "$LIB/substrate.sh"
# shellcheck source=../_lib/leftovers.sh
source "$LIB/leftovers.sh"

ex_init "$(dirname "${BASH_SOURCE[0]}")"

AGENT="triage-agent"
AGENT_REF="$EX_NAMESPACE/$AGENT"
TOPIC="ex07.alerts.v1"
DEAD_LETTER_TOPIC="$TOPIC.dlq"
CONSUMER_GROUP="ex07.alerts"
GATEWAY_URL="http://agentgateway.agentgateway.svc.cluster.local:8080"
AGENT_URL="$GATEWAY_URL/agents/$AGENT_REF"
# The platform's grants for this example (kagent tier, manifests/agent-callers.yaml).
ROUTE_NAMESPACE="kagent-system"
ROUTE="agent-caller-$EX_NAMESPACE"
IMAGE_REPO="ghcr.io/archistrate/workloads/examples/$EX_NAME/waker"

# Identities: Keycloak client = KafkaUser = ex-07-ambient-agent-<component>. The secret
# lives in Secret <client>-oidc-client in `keycloak` (the CR's secretRef) and in Secret
# client-<component> here (client-id, client-secret). deploy.sh generates them.
COMPONENTS=(events waker lab)
client_id() { printf '%s-%s' "$EX_APP" "$1"; }
client_secret() { # <component>: empty if the Secret is absent
  kubectl -n "$EX_NAMESPACE" get secret "client-$1" -o jsonpath='{.data.client-secret}' 2>/dev/null | base64 -d || true
}

# secret_apply <namespace> <name> <key=value...>: a labelled Secret.
secret_apply() {
  local namespace="$1" name="$2" pair args=(); shift 2
  for pair in "$@"; do args+=("--from-literal=$pair"); done
  kubectl -n "$namespace" create secret generic "$name" "${args[@]}" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
}

# client_secrets_ensure: keep existing secrets, create missing ones, in both namespaces.
client_secrets_ensure() {
  local c secret
  for c in "${COMPONENTS[@]}"; do
    secret="$(client_secret "$c")"
    [[ -n "$secret" ]] || secret="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
    secret_apply "$EX_NAMESPACE" "client-$c" "client-id=$(client_id "$c")" "client-secret=$secret"
    secret_apply "$EX_KC_NAMESPACE" "$(client_id "$c")-oidc-client" "client-secret=$secret"
    ex_ok "client $(client_id "$c"): secret in $EX_KC_NAMESPACE and $EX_NAMESPACE"
  done
}

# kc_clients_wait: every KeycloakOIDCClient of the example reconciled without errors.
kc_clients_wait() {
  local deadline=$((SECONDS + EX_TIMEOUT)) pending
  while :; do
    pending="$(kubectl -n "$EX_KC_NAMESPACE" get keycloakoidcclients -l "$EX_SELECTOR" -o json \
      | jq -r '.items[] | select((.status.observedGeneration // 0) < .metadata.generation
                or ([.status.conditions[]? | select(.type == "HasErrors" and .status == "False")] | length) == 0)
                | .metadata.name')"
    [[ -z "$pending" ]] && { ex_ok "Keycloak clients reconciled"; return 0; }
    (( SECONDS < deadline )) || ex_die "Keycloak clients not reconciled within ${EX_TIMEOUT}s: $(tr '\n' ' ' <<<"$pending")"
    sleep 3
  done
}

# waker_sessions <list|delete>: the kagent conversations the waker started. Its client
# owns them, so only a token of that client can list or delete them.
waker_sessions() {
  local secret token
  secret="$(client_secret waker)"
  [[ -n "$secret" ]] || { echo "Secret $EX_NAMESPACE/client-waker is missing" >&2; return 1; }
  token="$(ex_oidc_client_token "$(client_id waker)" "$secret")"
  [[ -n "$token" ]] || { echo "no token for $(client_id waker)" >&2; return 1; }
  AGENT_USER_TOKEN="$token" "$(ex_platform_script scripts/kagent/sessions-as.sh)" "$(client_id waker)" "$1" "$AGENT_REF"
}

# schedule_now <time>: a copy of the deployed schedule that ticks every 15 seconds, each time
# as the slot <time>. All its ticks are therefore one event, which may start one agent run.
# Every tick is a call that counts against the route's limit: delete it after a few.
schedule_now() {
  kubectl -n "$EX_NAMESPACE" get eventsources.argoproj.io schedule -o json | jq --arg at "$1" '
    {apiVersion, kind, metadata: {name: "schedule-now", namespace: .metadata.namespace, labels: .metadata.labels}, spec}
    | .spec.calendar.review |= (del(.schedule, .timezone) | .interval = "15s" | .metadata.at = $at)' \
    | kubectl apply -f - >/dev/null
}

# eventsource_delete <name...>: delete them and wait until their pods are gone too.
eventsource_delete() {
  local name
  kubectl -n "$EX_NAMESPACE" delete eventsources.argoproj.io "$@" --ignore-not-found --wait=true --timeout=120s >/dev/null || return 1
  for name in "$@"; do
    [[ -z "$(kubectl -n "$EX_NAMESPACE" get pods -l "eventsource-name=$name" -o name)" ]] \
      || kubectl -n "$EX_NAMESPACE" wait pods -l "eventsource-name=$name" --for=delete --timeout=120s >/dev/null || return 1
  done
}

# eventsource_log <name>
eventsource_log() { kubectl -n "$EX_NAMESPACE" logs -l "eventsource-name=$1" --tail=-1 2>/dev/null || true; }

# waker_image: what the Deployment runs, so the Jobs use the same image.
waker_image() {
  kubectl -n "$EX_NAMESPACE" get deployment waker -o jsonpath='{.spec.template.spec.containers[0].image}'
}

# waker_log: the waker's log, one JSON object per line.
waker_log() { kubectl -n "$EX_NAMESPACE" logs deployment/waker --tail=-1 2>/dev/null | grep '^{' || true; }

# waker_job <component> <waker args...>: run the waker's image once as that identity, print its
# output, delete the Job, and return the container's exit code.
waker_job() {
  local identity="$1" job args image deadline phase="" code; shift
  job="lab-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
  args="$(printf '%s\n' "$@" | jq -R . | jq -sc .)"
  image="$(waker_image)" || return 2
  kubectl apply -f - >/dev/null <<EOF || return 2
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  namespace: $EX_NAMESPACE
  labels: {$EX_NAME_LABEL: "$EX_NAME", app.kubernetes.io/name: lab}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  activeDeadlineSeconds: 240
  template:
    metadata:
      labels: {$EX_NAME_LABEL: "$EX_NAME", app.kubernetes.io/name: lab}
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: lab
          image: $image
          args: $args
          env:
            - {name: RUST_LOG, value: error}
            - {name: WAKER_KAFKA_BOOTSTRAP, value: "$EX_KAFKA_BOOTSTRAP"}
            - {name: WAKER_KAFKA_CA, value: /etc/waker/kafka-ca/ca.crt}
            - {name: WAKER_TOKEN_ENDPOINT, value: "$EX_KAFKA_TOKEN_ENDPOINT"}
            - {name: WAKER_EXTRA_CA, value: /etc/archistrate/gateway-ca/ca.crt}
            - {name: WAKER_CLIENT_ID, valueFrom: {secretKeyRef: {name: client-$identity, key: client-id}}}
            - {name: WAKER_CLIENT_SECRET, valueFrom: {secretKeyRef: {name: client-$identity, key: client-secret}}}
          resources: {requests: {cpu: 10m, memory: 32Mi}, limits: {cpu: 500m, memory: 128Mi}}
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: ["ALL"]}}
          volumeMounts:
            - {name: tmp, mountPath: /tmp}
            - {name: kafka-ca, mountPath: /etc/waker/kafka-ca, readOnly: true}
            - {name: gateway-ca, mountPath: /etc/archistrate/gateway-ca, readOnly: true}
      volumes:
        - {name: tmp, emptyDir: {}}
        - {name: kafka-ca, secret: {secretName: kafka-cluster-ca}}
        - {name: gateway-ca, configMap: {name: kind-gateway-ca, optional: true}}
EOF
  deadline=$((SECONDS + 270))
  while (( SECONDS < deadline )); do
    phase="$(kubectl -n "$EX_NAMESPACE" get pods -l "job-name=$job" -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)"
    [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
    sleep 1
  done
  kubectl -n "$EX_NAMESPACE" logs "job/$job" 2>/dev/null || true
  code="$(kubectl -n "$EX_NAMESPACE" get pods -l "job-name=$job" \
    -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
  kubectl -n "$EX_NAMESPACE" delete job "$job" --cascade=foreground --wait=true --timeout=60s >/dev/null 2>&1 || true
  [[ -n "$code" ]] || { echo "job $job did not finish (phase ${phase:-unknown})" >&2; return 2; }
  return "$code"
}
