# shellcheck shell=bash
# shellcheck disable=SC2034  # settings read by deploy.sh, verify.sh and teardown.sh
# Shared by deploy.sh, verify.sh and teardown.sh of example 11-kafka-markets.
LIB="$(cd "$(dirname "${BASH_SOURCE[0]}")/../_lib" && pwd)"
# shellcheck source=../_lib/guard.sh
source "$LIB/guard.sh"
# shellcheck source=../_lib/argocd.sh
source "$LIB/argocd.sh"
# shellcheck source=../_lib/keycloak.sh
source "$LIB/keycloak.sh"
# shellcheck source=../_lib/kafka.sh
source "$LIB/kafka.sh"
# shellcheck source=../_lib/rustfs.sh
source "$LIB/rustfs.sh"
# shellcheck source=../_lib/leftovers.sh
source "$LIB/leftovers.sh"
# shellcheck source=../_lib/oidc.sh
source "$LIB/oidc.sh"
# shellcheck source=../_lib/polaris.sh
source "$LIB/polaris.sh"

ex_init "$(dirname "${BASH_SOURCE[0]}")"

# Kafka identities (DESIGN §4.1): Keycloak client = KafkaUser = principal
# ex-11-kafka-markets-<component>. Its secret lives in Secret
# <client>-oidc-client in `keycloak` (the CR's secretRef) and in Secret
# kafka-client-<component> here (client-id, client-secret). deploy.sh generates
# them; nothing is committed.
COMPONENTS=(market-sim console-bff auditor lab lake-sink lab-consumer spark ch-sink connect)
client_id() { printf '%s-%s' "$EX_APP" "$1"; }
kc_secret() { printf '%s-oidc-client' "$(client_id "$1")"; }
ns_secret() { printf 'kafka-client-%s' "$1"; }
# assign-only readers need Describe on this group (kafka-users.yaml).
reader_group() {
  case "$1" in
    console-bff) echo ex11.console.reader ;;
    *) echo "ex11.$1.reader" ;;
  esac
}

IMAGE_REPO="ghcr.io/archistrate/workloads/examples/11-kafka-markets/services"
CONSOLE_IMAGE_REPO="ghcr.io/archistrate/workloads/examples/11-kafka-markets/kafka-console"
JOB_CA_SECRET="ex11-lab-kafka-ca"
BUCKET="$EX_NAMESPACE"
# RustFS policies per ServiceAccount (DESIGN §4.3): lake-sink and kafka-console (K.4a), spark (K.5;
# reports/ holds the reconcile runs' results).
RUSTFS_GRANTS=("lake-sink raw/:rw" "spark checkpoints/:rw raw/:ro reports/:rw" "kafka-console *:ro")
RUSTFS_SAS=(lake-sink spark kafka-console)
KAFKA_TOPICS_FILE="$EX_DIR/prereq/kafka-topics.yaml"
# Iceberg namespace lakehouse.ex11_markets and nothing else (DESIGN §4.3, K.5a):
# Spark writes it, the console's BFF reads its metadata.
ICEBERG_NAMESPACE="ex11_markets"
POLARIS_GRANTS=("writer:rw spark" "reader:ro console-bff")
# The Spark bars stream: the console creates it with this name and label (K.5a).
SPARK_APP="ex11-bars-stream"

# ---- ClickHouse (K.7a, DESIGN §7.6), optional ----------------------------------
# The platform owns the database, its three users and the Kafka collection (its
# ADR 0010); the example owns the tables and views. EX11_CLICKHOUSE: auto (★: on
# when the platform has granted it), 0 (off) or 1 (required).
: "${EX11_CLICKHOUSE:=auto}"
CH_NAMESPACE="clickhouse"
CH_GRANT_SECRET="clickhouse-user-ex11-markets"
CH_CREDENTIALS_FILE="$EX_DIR/clickhouse/credentials.yaml"
CH_SECRETS=(clickhouse-owner clickhouse-ch-sink clickhouse-console)
# The Kafka engine's group. The grant fixes its name, so the prefix ex11. doesn't cover it.
CH_GROUP="clickhouse.ex11_markets"

clickhouse_granted() {
  kubectl -n "$CH_NAMESPACE" get secret "$CH_GRANT_SECRET" >/dev/null 2>&1
}

# clickhouse_wanted: deploy with ClickHouse?
clickhouse_wanted() {
  case "$EX11_CLICKHOUSE" in
    0) return 1 ;;
    1) clickhouse_granted || ex_die "EX11_CLICKHOUSE=1, but Secret $CH_NAMESPACE/$CH_GRANT_SECRET doesn't exist: the ClickHouse tier or its grant for this example is missing." ;;
    auto) clickhouse_granted ;;
    *) ex_die "EX11_CLICKHOUSE must be auto, 0 or 1 (got '$EX11_CLICKHOUSE')." ;;
  esac
}

# ch_credentials_apply: the three users' Secrets, through ESO.
ch_credentials_apply() {
  local deadline=$((SECONDS + 120)) s
  kubectl apply -f "$CH_CREDENTIALS_FILE" >/dev/null || return 1
  for s in "${CH_SECRETS[@]}"; do
    until kubectl -n "$EX_NAMESPACE" get secret "$s" >/dev/null 2>&1; do
      (( SECONDS < deadline )) || { printf '    Secret %s was not copied from %s\n' "$s" "$CH_NAMESPACE" >&2; return 1; }
      sleep 2
    done
  done
}

# ---- Kafka Connect (K.7b, DESIGN §7.6), optional ---------------------------------
# It writes to the same database, so it needs ClickHouse, and from the platform (P10):
# Strimzi's operator watching this namespace, and the connector's ClickHouse user.
# EX11_CONNECT: auto (★: on when both are there), 0 (off, saves a JVM of ~0.7 GiB) or
# 1 (required).
: "${EX11_CONNECT:=auto}"
CONNECT_GRANT_SECRET="clickhouse-user-ex11-markets-connect"
CONNECT_CREDENTIALS_FILE="$EX_DIR/clickhouse/connect-credentials.yaml"
CONNECT_SECRET="clickhouse-connect"
CONNECT_CLUSTER="ex11"
CONNECT_POD="ex11-connect-0"
CONNECTOR="trades"
CONNECT_GROUP="ex11.connect.trades"

connect_granted() {
  kubectl -n "$CH_NAMESPACE" get secret "$CONNECT_GRANT_SECRET" >/dev/null 2>&1 \
    && kubectl -n "$EX_NAMESPACE" get rolebinding strimzi-cluster-operator-watched >/dev/null 2>&1
}

# connect_wanted: deploy with Kafka Connect? Only asked when ClickHouse is on.
connect_wanted() {
  case "$EX11_CONNECT" in
    0) return 1 ;;
    1) connect_granted || ex_die "EX11_CONNECT=1, but the platform hasn't granted it (its step P10): Secret $CH_NAMESPACE/$CONNECT_GRANT_SECRET or the operator's RoleBinding strimzi-cluster-operator-watched in $EX_NAMESPACE is missing." ;;
    auto) connect_granted ;;
    *) ex_die "EX11_CONNECT must be auto, 0 or 1 (got '$EX11_CONNECT')." ;;
  esac
}

# connect_credentials_apply: the connector's Secret, through ESO. After ch_credentials_apply, whose SecretStore it uses.
connect_credentials_apply() {
  local deadline=$((SECONDS + 120))
  kubectl apply -f "$CONNECT_CREDENTIALS_FILE" >/dev/null || return 1
  until kubectl -n "$EX_NAMESPACE" get secret "$CONNECT_SECRET" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { printf '    Secret %s was not copied from %s\n' "$CONNECT_SECRET" "$CH_NAMESPACE" >&2; return 1; }
    sleep 2
  done
}

# connect_crash <seconds> <delay in ms>: kill -9 the worker's JVM while the exactly-once
# connector is inside an INSERT: its state says "before" for as long as that one takes. The
# watching happens in the worker's own pod, over one connection (a look every 4-8 ms), with the
# console's user, which may SELECT. The kill follows the first sight after the delay: late
# enough for the rows to be in the table, early enough for the state not to say "after". How
# long "before" lasts depends on the machine (65-95 ms on an amd64 workstation, 10-35 ms on the
# Mac), so connect_delay measures it.
# Prints "<partition> <first> <last> <landed>" of the batch; landed: 1 = its rows are in the
# table, 0 = the kill came first. Exit status 1: no INSERT in time, nothing was killed. 2: the
# INSERT was over, a plain crash.
# The pod is replaced after the kill: a container that crashes repeatedly waits longer and
# longer (CrashLoopBackOff). The new pod answers what the crash left, before its JVM is up.
# shellcheck disable=SC2016 # runs in the pod
CONNECT_ASK='
read -r user
read -r password
ask() { # <sql>
  curl -sN --max-time 10 --cacert /mnt/platform-ca/ca.crt -H "X-ClickHouse-User: $user" -H "X-ClickHouse-Key: $password" \
    "https://clickhouse.clickhouse.svc.cluster.local:8443/?database=ex11_markets" -d "$1 FORMAT TSV"
}
watch() { # <seconds>: a line per look, while a batch is in flight
  timeout "$1" curl -sN --fail-early --cacert /mnt/platform-ca/ca.crt -H "X-ClickHouse-User: $user" -H "X-ClickHouse-Key: $password" \
    "https://clickhouse.clickhouse.svc.cluster.local:8443/?database=ex11_markets&query_id=ex11-watch-$$-[1-1000000]" -d "$before FORMAT TSV"
}
before="SELECT toInt32(splitByChar(\$\$-\$\$, key)[-1]) AS p, minOffset, maxOffset FROM connect_state WHERE state = \$\$BEFORE_PROCESSING\$\$"
'
# shellcheck disable=SC2016 # runs in the pod
CONNECT_WATCH="$CONNECT_ASK"'
for p in /proc/[0-9]*; do
  if [ "$(cat "$p/comm" 2>/dev/null)" = java ]; then jvm=$(basename "$p"); fi
done
watch "$1" | {
  read -r batch || exit 1
  sleep "$2"
  echo "$batch"
  kill -9 "$jvm"
}'
# From the first to the last sight of each of 8 batches; half of the median, in ms.
# shellcheck disable=SC2016 # runs in the pod
CONNECT_PACE="$CONNECT_ASK"'
watch "$1" | {
  batch="" n=0
  while (( n <= 8 )) && read -r line; do
    t="${EPOCHREALTIME/./}"
    if [ "$line" != "$batch" ]; then
      [ -z "$batch" ] || echo $((last - first))
      batch="$line" first="$t" n=$((n + 1))
    fi
    last="$t"
  done
} | sort -n | awk "{ v[NR] = \$1 } END { if (NR < 4) exit 1; printf \"%d\\n\", v[int((NR + 1) / 2)] / 2000 }"'
# shellcheck disable=SC2016 # runs in the pod
CONNECT_LEFT="$CONNECT_ASK"'
ask "$before" | grep -qx "$1.$2.$3" || { echo over; exit 0; }
ask "SELECT toUInt8(count() > 0) FROM trades_connect WHERE kafka_partition = $1 AND kafka_offset = $3"'
connect_exec() { # <script> <args...>: with the console's ClickHouse user on stdin
  local script="$1"; shift
  kubectl -n "$EX_NAMESPACE" get secret clickhouse-console -o json | jq -r '.data | .username, .password | @base64d' \
    | kubectl -n "$EX_NAMESPACE" exec -i "$CONNECT_POD" -- bash -c "$script" crash "$@" 2>/dev/null
}
connect_crash() {
  local hit left="" delay deadline
  delay="$(printf '0.%03d' "$2")"
  read -r -a hit <<<"$(connect_exec "$CONNECT_WATCH" "$1" "$delay")"
  (( ${#hit[@]} == 3 )) || return 1
  kubectl -n "$EX_NAMESPACE" delete pod "$CONNECT_POD" --grace-period=0 --force >/dev/null 2>&1 || true
  deadline=$((SECONDS + 60))
  until left="$(connect_exec "$CONNECT_LEFT" "${hit[@]}")" && [[ -n "$left" ]]; do
    (( SECONDS < deadline )) || { printf '    no answer from the new %s\n' "$CONNECT_POD" >&2; return 1; }
    sleep 0.5
  done
  [[ "$left" != over ]] || return 2
  printf '%s %s\n' "${hit[*]}" "$left"
}
connect_back() { kubectl -n "$EX_NAMESPACE" wait "pod/$CONNECT_POD" --for=condition=Ready --timeout=240s >/dev/null; }
# connect_delay <seconds>: the delay for connect_crash, from what the running connector does.
connect_delay() { connect_exec "$CONNECT_PACE" "$1"; }
# connect_crash_inside <seconds>: the same with a measured delay, and again, earlier, if the INSERT was over.
connect_crash_inside() {
  local try status delay
  delay="$(connect_delay "$1")" && [[ -n "$delay" ]] || return 1
  for try in 1 2 3 4 5; do
    status=0
    connect_crash "$1" "$delay" || status=$?
    (( status == 2 )) || return "$status"
    printf '    crash %s came after the INSERT (%s ms after its first sight)\n' "$try" "$delay" >&2
    delay=$((delay * 2 / 3))
    connect_back || return 1
  done
  return 1
}

# ch_schema <apply|apply-connect|drop|list|repair> [secret]: run `ch-sink schema` once as a Job, as the
# user in [secret] (★ clickhouse-owner); apply-connect adds the tables of Kafka Connect. Its
# log goes to stdout; returns its exit code.
ch_schema() {
  local action="$1" secret="${2:-clickhouse-owner}" image job deadline phase="" code
  local args="\"$action\""
  [[ "$action" != apply-connect ]] || args='"apply", "--connect"'
  image="$(services_image)" || { echo "    the services image is not pinned" >&2; return 2; }
  job="ex11-clickhouse-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
  kubectl apply -f - >/dev/null <<EOF || return 2
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  namespace: $EX_NAMESPACE
  labels: {$EX_NAME_LABEL: "$EX_NAME", app.kubernetes.io/name: ex11-clickhouse}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  activeDeadlineSeconds: 180
  template:
    metadata:
      labels: {$EX_NAME_LABEL: "$EX_NAME", app.kubernetes.io/name: ex11-clickhouse}
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: job
          image: $image
          command: ["/usr/local/bin/ch-sink", "schema", $args]
          env:
            - {name: EX11_CH_URL, value: "https://clickhouse.$CH_NAMESPACE.svc.cluster.local:8443"}
            - {name: EX11_CH_CA, value: /etc/archistrate/platform-ca/ca.crt}
            - {name: EX11_CH_USER, valueFrom: {secretKeyRef: {name: $secret, key: username}}}
            - {name: EX11_CH_PASSWORD, valueFrom: {secretKeyRef: {name: $secret, key: password}}}
            - {name: EX11_CH_KAFKA_COLLECTION, valueFrom: {secretKeyRef: {name: clickhouse-owner, key: kafka-collection}}}
          resources: {requests: {cpu: 10m, memory: 32Mi}, limits: {cpu: 500m, memory: 128Mi}}
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: ["ALL"]}}
          volumeMounts:
            - {name: platform-ca, mountPath: /etc/archistrate/platform-ca, readOnly: true}
      volumes:
        - {name: platform-ca, configMap: {name: platform-ca-bundle}}
EOF
  deadline=$((SECONDS + 240))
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

# ch_schema_apply <apply|apply-connect>: retried, because a new grant's Kafka collection reaches the servers within ~2 minutes.
ch_schema_apply() {
  local out action="$1" deadline=$((SECONDS + 240))
  until out="$(ch_schema "$action")"; do
    (( SECONDS < deadline )) || { printf '%s\n' "$out" >&2; return 1; }
    sleep 15
  done
  printf '%s\n' "$out" >&2
}

# pinned_image <repo>: the pinned image (repo@digest) from manifests/kustomization.yaml.
pinned_image() {
  local digest
  digest="$(yq -r ".images[]? | select(.name == \"$1\") | .digest // \"\"" "$EX_DIR/manifests/kustomization.yaml")"
  [[ -n "$digest" ]] || return 1
  printf '%s@%s\n' "$1" "$digest"
}
services_image() { pinned_image "$IMAGE_REPO"; }
console_image() { pinned_image "$CONSOLE_IMAGE_REPO"; }

new_secret() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }

# client_secrets_ensure: keep existing secrets, create missing ones, in both namespaces.
client_secrets_ensure() {
  local c secret
  for c in "${COMPONENTS[@]}"; do
    secret="$(kubectl -n "$EX_NAMESPACE" get secret "$(ns_secret "$c")" -o jsonpath='{.data.client-secret}' 2>/dev/null | base64 -d || true)"
    [[ -n "$secret" ]] || secret="$(new_secret)"
    kubectl -n "$EX_NAMESPACE" create secret generic "$(ns_secret "$c")" \
      --from-literal=client-id="$(client_id "$c")" --from-literal=client-secret="$secret" --dry-run=client -o yaml \
      | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
    kubectl -n "$EX_KC_NAMESPACE" create secret generic "$(kc_secret "$c")" \
      --from-literal=client-secret="$secret" --dry-run=client -o yaml \
      | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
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

# lab <component> <ex11-lab args...>: run ex11-lab as that identity; its log on stdout.
lab() {
  local who="$1" image; shift
  image="$(services_image)" || ex_die "the services image is not pinned (scripts/images/pin.sh examples/$EX_NAME)."
  ex_kafka_job ex11-lab "$image" "$(ns_secret "$who")" "$(reader_group "$who")" -- "$@"
}

# lab_unauthenticated <args...>: ex11-lab with an unsigned JWT instead of a token.
lab_unauthenticated() {
  local image
  image="$(services_image)" || ex_die "the services image is not pinned."
  ex_kafka_job ex11-lab "$image" - ex11.lab.reader -- "$@"
}

# control_spec: the first control record from EX11_UNIVERSE/_SPEED/_RATE/_SEED (unset = Git default).
control_spec() {
  jq -cn --arg u "${EX11_UNIVERSE:-}" --arg s "${EX11_SPEED:-}" --arg r "${EX11_RATE:-}" --arg seed "${EX11_SEED:-}" '
    {running: true}
    + (if $u == "" then {} else {universe: ($u | tonumber)} end)
    + (if $s == "" then {} else {speed: ($s | tonumber)} end)
    + (if $r == "" then {} else {rate: ($r | tonumber)} end)
    + (if $seed == "" then {} else {seed: ($seed | tonumber)} end)'
}

# ---- The console (K.2, DESIGN §4.2) -------------------------------------------
# Login client (oauth2-proxy): its secret goes into `keycloak` (the CR's
# secretRef) and, with the cookie secret, into Secret kafka-console-oauth2-proxy.
CONSOLE_CLIENT="$EX_APP-console"
CONSOLE_PROXY_SECRET="kafka-console-oauth2-proxy"
: "${EX11_CONSOLE_URL:=https://kafka-lab.kind.archistrate.dev}"
# Throwaway users: <role> -> groups. Passwords in Secret console-users (key = role).
CONSOLE_USERS=(viewer admin nobody)
console_user() { printf '%s-%s' "$EX_APP" "$1"; }
console_user_groups() {
  case "$1" in
    viewer) echo kafka-viewers ;;
    admin) echo kafka-admins ;;
    nobody) echo "" ;;
  esac
}
CONSOLE_USERS_SECRET="console-users"

# console_secrets_ensure: keep existing secrets, create missing ones.
console_secrets_ensure() {
  local secret cookie
  secret="$(kubectl -n "$EX_NAMESPACE" get secret "$CONSOLE_PROXY_SECRET" -o jsonpath='{.data.client-secret}' 2>/dev/null | base64 -d || true)"
  cookie="$(kubectl -n "$EX_NAMESPACE" get secret "$CONSOLE_PROXY_SECRET" -o jsonpath='{.data.cookie-secret}' 2>/dev/null | base64 -d || true)"
  [[ -n "$secret" ]] || secret="$(new_secret)"
  # oauth2-proxy needs a 16-, 24- or 32-byte cookie secret: 32 hex characters.
  [[ -n "$cookie" ]] || cookie="$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
  kubectl -n "$EX_NAMESPACE" create secret generic "$CONSOLE_PROXY_SECRET" \
    --from-literal=client-id="$CONSOLE_CLIENT" --from-literal=client-secret="$secret" \
    --from-literal=cookie-secret="$cookie" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
  kubectl -n "$EX_KC_NAMESPACE" create secret generic "$CONSOLE_CLIENT-oidc-client" \
    --from-literal=client-secret="$secret" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
  ex_ok "client $CONSOLE_CLIENT: secret in $EX_KC_NAMESPACE and $EX_NAMESPACE/$CONSOLE_PROXY_SECRET"
}

# console_password <role>: the stored password, empty if absent.
console_password() {
  kubectl -n "$EX_NAMESPACE" get secret "$CONSOLE_USERS_SECRET" -o jsonpath="{.data.$1}" 2>/dev/null | base64 -d || true
}

# console_users_ensure: the three throwaway users with their stored (or new) passwords.
console_users_ensure() {
  local role args=() password groups
  for role in "${CONSOLE_USERS[@]}"; do
    password="$(console_password "$role")"
    [[ -n "$password" ]] || password="$(new_secret)"
    args+=(--from-literal="$role=$password")
  done
  kubectl -n "$EX_NAMESPACE" create secret generic "$CONSOLE_USERS_SECRET" "${args[@]}" --dry-run=client -o yaml \
    | kubectl label --local -f - "$EX_SELECTOR" -o yaml | kubectl apply -f - >/dev/null
  for role in "${CONSOLE_USERS[@]}"; do
    groups="$(console_user_groups "$role")"
    # shellcheck disable=SC2086  # empty for `nobody`: no group
    ex_kc_user_ensure "$(console_user "$role")" "$(console_password "$role")" $groups
  done
}

# ---- Faults (DESIGN §11.1) ----------------------------------------------------
# Cut a pod off the network, whatever the CNI: an ephemeral container in the pod's
# own network namespace sends everything but the replies to the kubelet's probes
# into a blackhole. A NetworkPolicy can't do this on kind: kindnet evaluates new
# connections only, so a consumer keeps the ones it has (K.6a). With addresses,
# only those are unreachable (a leader without its followers, K.6b). It heals itself
# after CUT_SECONDS. Both functions do nothing if there is nothing left to do.
# CUT_NAMESPACE: the pod's namespace (★ the example's).
CUT_IMAGE="ghcr.io/archistrate/images/busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"
: "${CUT_SECONDS:=600}"
# shellcheck disable=SC2016 # runs in the pod
CUT_SCRIPT='set -e
max=$1; shift
gw=$(ip route | sed -n "s/^default via \([^ ]*\).*/\1/p")
[ $# -gt 0 ] || set -- default
for to in "$@"; do ip route add blackhole "$to" table 100; done
ip rule add pref 1 to "$gw" lookup main
ip rule add pref 2 lookup 100
echo CUT
n=0; while [ ! -e /tmp/rejoin ] && [ $n -lt "$max" ]; do n=$((n + 1)); sleep 1; done
ip rule del pref 2; ip rule del pref 1; ip route flush table 100
echo BACK'
cut_container() { # <pod>: the running ephemeral container that cuts it off, empty if none
  kubectl -n "${CUT_NAMESPACE:-$EX_NAMESPACE}" get pod "$1" -o json 2>/dev/null \
    | jq -r '[.status.ephemeralContainerStatuses[]? | select((.name | startswith("cut-")) and .state.running) | .name] | last // empty'
}
ex11_cut() { # <pod> [address...]: returns once nothing (or nothing to those addresses) leaves the pod any more
  local pod="$1" ns="${CUT_NAMESPACE:-$EX_NAMESPACE}" name deadline; shift
  [[ -z "$(cut_container "$pod")" ]] || return 0
  name="cut-$(date +%s)"
  kubectl -n "$ns" get pod "$pod" -o json \
    | jq -c --arg n "$name" --arg i "$CUT_IMAGE" --arg s "$CUT_SCRIPT" --arg max "$CUT_SECONDS" '.spec.ephemeralContainers += [{name: $n, image: $i,
        command: (["sh", "-c", $s, "cut", $max] + $ARGS.positional),
        securityContext: {runAsUser: 0, runAsNonRoot: false, allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"], add: ["NET_ADMIN"]}}}]' --args "$@" \
    | kubectl replace --raw "/api/v1/namespaces/$ns/pods/$pod/ephemeralcontainers" -f - >/dev/null || return 1
  deadline=$((SECONDS + 60))
  until [[ "$(kubectl -n "$ns" logs "$pod" -c "$name" 2>/dev/null)" == *CUT* ]]; do
    (( SECONDS < deadline )) || { printf '    %s: not cut off within 60 s\n' "$pod" >&2; return 1; }
    sleep 0.5
  done
}
ex11_uncut() { # <pod>
  local name
  name="$(cut_container "$1")"
  [[ -z "$name" ]] || kubectl -n "${CUT_NAMESPACE:-$EX_NAMESPACE}" exec "$1" -c "$name" -- touch /tmp/rejoin
}
# A crash as the rest of the system sees it. A forced delete alone isn't one: the
# kubelet still sends SIGTERM and waits 2 s, enough to commit and to leave the
# group (K.6a). Cut off first, none of that gets out.
ex11_kill_pod() { # <pod>
  ex11_cut "$1" && kubectl -n "$EX_NAMESPACE" delete pod "$1" --grace-period=0 --force >/dev/null 2>&1
}
