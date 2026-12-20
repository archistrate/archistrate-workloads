# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Kafka helpers for examples (pre-tenancy compromise: KafkaTopic/KafkaUser CRs
# in the platform's `kafka` namespace, applied by deploy.sh).
#
#   ex_kafka_wait_ready <kind> [timeout]
#                     wait until every <kind> (kafkatopics | kafkausers) in
#                     namespace kafka with the example label is Ready
#   ex_kafka_ca_secret <secret>
#                     copy the Strimzi cluster CA (public ca.crt only) into the
#                     example namespace for script-run Jobs, which may run when
#                     the example's own ExternalSecret copy is gone (teardown)
#   ex_kafka_job <name> <image> <client-secret> <reader-group> -- <args...>
#                     run <image> once as a Job in the example namespace with
#                     the identity in Secret <client-secret> (keys client-id,
#                     client-secret; client-id "-" = an unsigned JWT, i.e. no
#                     valid token), print its log (stdout), delete it, and return the
#                     container's exit code
#
#   EX_KAFKA_NAMESPACE        kafka
#   EX_KAFKA_CLUSTER          kafka
#   EX_KAFKA_BOOTSTRAP        kafka-kafka-bootstrap.kafka.svc:9096 (the `internal` listener)
#   EX_KAFKA_TOKEN_ENDPOINT   https://iam.kind.archistrate.dev/realms/platform/protocol/openid-connect/token
#                             (the public issuer; resolves in-cluster through the CoreDNS rewrite)
#   EX_KAFKA_JOB_TIMEOUT      seconds a Job may run (600)
# The listener admits the example namespace only once the platform lists it
# (platform ADR 0010).
# ---------------------------------------------------------------------------

# shellcheck source=config.sh
source "$(dirname "${BASH_SOURCE[0]}")/config.sh"

: "${EX_KAFKA_NAMESPACE:=kafka}"
: "${EX_KAFKA_CLUSTER:=kafka}"
: "${EX_KAFKA_BOOTSTRAP:=kafka-kafka-bootstrap.kafka.svc:9096}"
: "${EX_KAFKA_TOKEN_ENDPOINT:=https://iam.kind.archistrate.dev/realms/platform/protocol/openid-connect/token}"
: "${EX_KAFKA_JOB_TIMEOUT:=600}"

ex_kafka_wait_ready() {
  local kind="$1" timeout="${2:-$EX_TIMEOUT}" deadline json pending
  deadline=$((SECONDS + timeout))
  while :; do
    json="$(kubectl -n "$EX_KAFKA_NAMESPACE" get "$kind" -l "$EX_SELECTOR" -o json)"
    pending="$(jq -r '.items[] | select(([.status.conditions[]? | select(.type == "Ready" and .status == "True")] | length) == 0
                      or (.status.observedGeneration // 0) < .metadata.generation) | .metadata.name' <<<"$json")"
    if [[ -z "$pending" ]]; then
      ex_ok "$(jq '.items | length' <<<"$json") $kind Ready"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      jq -r '.items[] | "  \(.metadata.name): \([.status.conditions[]? | "\(.type)=\(.status) \(.message // "")"] | join("; "))"' <<<"$json" >&2
      ex_die "$kind not Ready within ${timeout}s: $(tr '\n' ' ' <<<"$pending")"
    fi
    sleep 3
  done
}

ex_kafka_ca_secret() {
  local secret="$1" ca
  ca="$(kubectl -n "$EX_KAFKA_NAMESPACE" get secret "$EX_KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d)" \
    || ex_die "cannot read $EX_KAFKA_NAMESPACE/$EX_KAFKA_CLUSTER-cluster-ca-cert."
  kubectl -n "$EX_NAMESPACE" create secret generic "$secret" --from-literal=ca.crt="$ca" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml \
    | kubectl apply -f - >/dev/null
}

ex_kafka_job() {
  local name="$1" image="$2" identity="$3" reader_group="$4"; shift 4
  [[ "${1:-}" == "--" ]] && shift
  local job args deadline phase code=2 unsecured="0"
  job="$name-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
  [[ "$identity" == "-" ]] && unsecured="1"
  args="$(printf '%s\n' "$@" | jq -R . | jq -sc .)"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  namespace: $EX_NAMESPACE
  labels:
    $EX_NAME_LABEL: "$EX_NAME"
    app.kubernetes.io/name: $name
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  activeDeadlineSeconds: $EX_KAFKA_JOB_TIMEOUT
  template:
    metadata:
      labels:
        $EX_NAME_LABEL: "$EX_NAME"
        app.kubernetes.io/name: $name
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: job
          image: $image
          command: ["/usr/local/bin/ex11-lab"]
          args: $args
          env:
            - {name: EX11_KAFKA_BOOTSTRAP, value: "$EX_KAFKA_BOOTSTRAP"}
            - {name: EX11_KAFKA_CA, value: /etc/ex11/kafka-ca/ca.crt}
            - {name: EX11_OIDC_TOKEN_ENDPOINT, value: "$EX_KAFKA_TOKEN_ENDPOINT"}
            - {name: EX11_HTTPS_EXTRA_CA, value: /etc/archistrate/gateway-ca/ca.crt}
            - {name: EX11_KAFKA_READER_GROUP, value: "$reader_group"}
            - {name: EX11_KAFKA_UNSECURED_JWT, value: "$unsecured"}
            - {name: EX11_OIDC_CLIENT_ID, valueFrom: {secretKeyRef: {name: "${identity/#-/ex11-none}", key: client-id, optional: true}}}
            - {name: EX11_OIDC_CLIENT_SECRET, valueFrom: {secretKeyRef: {name: "${identity/#-/ex11-none}", key: client-secret, optional: true}}}
            - {name: RUST_LOG, value: warn}
          resources:
            requests: {cpu: 10m, memory: 32Mi}
            limits: {cpu: 500m, memory: 128Mi}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
          volumeMounts:
            - {name: tmp, mountPath: /tmp}
            - {name: kafka-ca, mountPath: /etc/ex11/kafka-ca, readOnly: true}
            - {name: gateway-ca, mountPath: /etc/archistrate/gateway-ca, readOnly: true}
      volumes:
        - {name: tmp, emptyDir: {}}
        - {name: kafka-ca, secret: {secretName: ex11-lab-kafka-ca}}
        - {name: gateway-ca, configMap: {name: kind-gateway-ca, optional: true}}
EOF
  deadline=$((SECONDS + EX_KAFKA_JOB_TIMEOUT + 60))
  while (( SECONDS < deadline )); do
    phase="$(kubectl -n "$EX_NAMESPACE" get pods -l "job-name=$job" -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)"
    [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
    sleep 2
  done
  kubectl -n "$EX_NAMESPACE" logs "job/$job" 2>/dev/null | sed 's/^/    /' || true
  code="$(kubectl -n "$EX_NAMESPACE" get pods -l "job-name=$job" \
    -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
  kubectl -n "$EX_NAMESPACE" delete job "$job" --cascade=foreground --wait=true --timeout=60s >/dev/null 2>&1 || true
  [[ -n "$code" ]] || { echo "    job $job did not finish (phase ${phase:-unknown})" >&2; return 2; }
  return "$code"
}
