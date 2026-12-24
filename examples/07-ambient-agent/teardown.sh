#!/usr/bin/env bash
# Tear down example 07-ambient-agent and prove nothing is left. Idempotent.
#
# Order matters. First the schedule, so no tick starts another run; then the Kafka
# EventSource and the Sensor, so no event does.
# Then the waker's kagent sessions: a session pins its Agent's Substrate actor template
# and golden tag (platform ADR 0008 decision 4), and only its creator can delete it,
# which here is the waker's Keycloak client. Then the Application, and last the
# clients, topics, ACLs and the consumer group. kagent's runtime-revision GC (1-minute
# sweep) then deletes the template and tag.
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"

ex_guard
ex_ate_login
# Tags reference their template by uid: remember the uids before the GC
# deletes the templates, so an orphaned tag still counts as a leftover.
mapfile -t TEMPLATE_UIDS < <(ex_ate_template_uids "$EX_NAMESPACE" "$AGENT")

ex_log "Stopping the schedule (auto-sync off, its EventSource deleted)"
app=0
if kubectl -n "$EX_ARGOCD_NAMESPACE" get application "$EX_APP" >/dev/null 2>&1; then
  app=1
  # Or else Argo CD puts it back.
  kubectl -n "$EX_ARGOCD_NAMESPACE" patch application "$EX_APP" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
fi
# schedule-now: from an interrupted verify.sh. Argo CD doesn't know it.
eventsource_delete schedule schedule-now
ex_ok "no schedule is running"

if (( app )); then
  ex_log "Stopping the events (EventSource and Sensor deleted)"
  kubectl -n "$EX_NAMESPACE" delete eventsources.argoproj.io,sensors.argoproj.io -l "$EX_SELECTOR" --wait=true --timeout=120s >/dev/null
  if [[ -n "$(kubectl -n "$EX_NAMESPACE" get pods -l 'sensor-name=alerts' -o name)" ]]; then
    kubectl -n "$EX_NAMESPACE" wait pods -l 'sensor-name=alerts' --for=delete --timeout=120s >/dev/null
  fi
fi

ex_log "Deleting the waker's kagent sessions"
if kubectl -n "$EX_KC_NAMESPACE" get keycloakoidcclient "$(client_id waker)" >/dev/null 2>&1; then
  if [[ -z "$(client_secret waker)" ]]; then
    # An interrupted teardown lost the Secret: give the clients new ones.
    client_secrets_ensure
    kc_clients_wait
  fi
  waker_sessions delete
else
  ex_ok "Keycloak client $(client_id waker) absent: no sessions to delete"
fi

ex_app_delete
# The EventBus's volume: a StatefulSet doesn't delete its claims.
kubectl -n "$EX_NAMESPACE" delete pvc -l 'eventbus-name=default' --wait=true --timeout=120s >/dev/null
ex_prereq_delete
for c in "${COMPONENTS[@]}"; do
  kubectl -n "$EX_NAMESPACE" delete secret "client-$c" --ignore-not-found >/dev/null
  kubectl -n "$EX_KC_NAMESPACE" delete secret "$(client_id "$c")-oidc-client" --ignore-not-found >/dev/null
done
ex_ok "client secrets deleted"

# The EventSource's consumer group. Without members and offsets the brokers drop it too, but
# only at their next 10-minute sweep. They refuse the delete while a member is still leaving:
# try until the group is off the list.
KAFKA_CLI="$(ex_platform_script scripts/kafka/kafka-cli.sh)"
consumer_group() {
  local groups
  groups="$("$KAFKA_CLI" kafka-consumer-groups --list)" || { echo "kafka consumer groups: query failed"; return; }
  grep -xF "$CONSUMER_GROUP" <<<"$groups" | sed 's/^/kafka consumer group /' || true
}
deadline=$((SECONDS + 90))
while [[ -n "$(consumer_group)" ]]; do
  (( SECONDS < deadline )) || ex_die "consumer group $CONSUMER_GROUP not deleted within 90s."
  "$KAFKA_CLI" kafka-consumer-groups --delete --group "$CONSUMER_GROUP" >/dev/null 2>&1 || sleep 5
done
ex_ok "consumer group $CONSUMER_GROUP absent"

# Objects without the example's label, for ex_leftovers. The platform owns the
# namespace, its (then empty) atespace and the route to the agent.
ex_extra_leftovers() {
  ex_ate_agent_objects "$EX_NAMESPACE" "$AGENT" "${TEMPLATE_UIDS[@]}" || echo "substrate atespace $EX_NAMESPACE: query failed"
  kubectl -n "$EX_NAMESPACE" get pods,pvc,deployments,statefulsets -o name | sed 's/^/kubernetes /'
  consumer_group
}

ex_log "Waiting for kagent's GC to delete $AGENT's Substrate objects and the pods (up to ${EX_TIMEOUT}s)"
deadline=$((SECONDS + EX_TIMEOUT))
while [[ -n "$(ex_extra_leftovers)" ]] && (( SECONDS < deadline )); do sleep 10; done
ex_leftovers
