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

ex_init "$(dirname "${BASH_SOURCE[0]}")"

# Kafka identities (DESIGN §4.1): Keycloak client = KafkaUser = principal
# ex-11-kafka-markets-<component>. Its secret lives in Secret
# <client>-oidc-client in `keycloak` (the CR's secretRef) and in Secret
# kafka-client-<component> here (client-id, client-secret). deploy.sh generates
# them; nothing is committed.
COMPONENTS=(market-sim console-bff auditor lab)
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
JOB_CA_SECRET="ex11-lab-kafka-ca"
BUCKET="$EX_NAMESPACE"
# RustFS policies per ServiceAccount (DESIGN §4.3); the SAs arrive with K.2-K.5.
RUSTFS_GRANTS=("lake-sink raw/:rw" "spark checkpoints/:rw raw/:ro" "kafka-console *:ro")
RUSTFS_SAS=(lake-sink spark kafka-console)
KAFKA_TOPICS_FILE="$EX_DIR/prereq/kafka-topics.yaml"

# services_image: the pinned image (repo@digest) from manifests/kustomization.yaml.
services_image() {
  local digest
  digest="$(yq -r ".images[]? | select(.name == \"$IMAGE_REPO\") | .digest // \"\"" "$EX_DIR/manifests/kustomization.yaml")"
  [[ -n "$digest" ]] || return 1
  printf '%s@%s\n' "$IMAGE_REPO" "$digest"
}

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
