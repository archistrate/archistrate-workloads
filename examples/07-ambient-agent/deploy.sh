#!/usr/bin/env bash
# Deploy example 07-ambient-agent: the Kafka topics, three Keycloak clients with their
# Kafka ACLs, then an Argo CD Application with the event pipeline (EventBus, EventSource,
# Sensor), the weekly schedule, the waker and the Agent. Idempotent.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
kubectl get namespace "$EX_NAMESPACE" >/dev/null 2>&1 \
  || ex_die "namespace $EX_NAMESPACE is missing. It is a platform-owned kagent agent namespace (archistrate-platform ADR 0008): the kagent tier creates it."
kubectl -n "$ROUTE_NAMESPACE" get httproute "$ROUTE" >/dev/null 2>&1 \
  || ex_die "HTTPRoute $ROUTE_NAMESPACE/$ROUTE is missing. The platform owns the route to this agent (kagent tier manifests/agent-callers.yaml)."
kubectl -n "$EX_ARGOCD_NAMESPACE" get appproject "$EX_ARGOCD_PROJECT" -o json \
  | jq -e '[.spec.namespaceResourceWhitelist[]? | select(.group == "argoproj.io") | .kind] | contains(["EventBus", "EventSource", "Sensor"])' >/dev/null \
  || ex_die "AppProject $EX_ARGOCD_PROJECT doesn't allow EventBus, EventSource and Sensor yet: re-run the platform's bootstrap (helm upgrade argocd, scripts/bootstrap/deploy-argo-cd.sh)."
ex_repo_credential

ex_log "Identities (Keycloak clients + secrets), topics and ACLs"
client_secrets_ensure
ex_prereq_apply
ex_kafka_wait_ready kafkatopics
ex_kafka_wait_ready kafkausers
kc_clients_wait

ex_app_apply
# The Agent is Healthy only once its golden snapshot exists (a few minutes on first sync).
ex_app_wait 600
ex_log "Deployed $EX_NAME. Next: $(dirname "$0")/verify.sh"
