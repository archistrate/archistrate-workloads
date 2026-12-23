#!/usr/bin/env bash
# Put the shared Kafka cluster back together after an experiment that stops brokers
# (D1, D2, O1, O2, O4), and check that everything on it works. Safe to run at any time.
#
# The experiments restore the cluster themselves. This is for when one was killed,
# or for the check afterwards:
#   1. uncordon the nodes the experiments cordoned (by their annotation; no others)
#   2. put cut-off brokers back on the network
#   3. wait until 3 brokers are up, every replica is in sync and the quorum has a leader
#   4. elect the preferred leaders; wait until the Kafka CR is Ready
#   5. report: Cruise Control off, Argo CD Applications, other consumer groups
#
# Usage: experiments/restore-brokers.sh [--check]     --check changes nothing
# (--watch <pid> <flag file>: what the experiments start as their watchdog)
# shellcheck disable=SC2015,SC2016  # `a && b || c`; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
# shellcheck source=brokers.sh
source "$(dirname "$0")/brokers.sh"

watch_over() { # <pid> <flag file>
  local try
  XP_BK_FLAG="$2"
  while kill -0 "$1" 2>/dev/null; do sleep 2; done
  sleep 1
  [[ -e "$XP_BK_FLAG" ]] || return 0 # it restored the cluster itself
  echo "$(date -u +%FT%TZ) $(cat "$XP_BK_FLAG") ended without restoring the brokers"
  for try in $(seq 60); do # the kind host may be unreachable for a while
    xp_brokers_restore && { echo "$(date -u +%FT%TZ) restored"; return 0; }
    echo "$(date -u +%FT%TZ) attempt $try failed"
    sleep 10
  done
  return 1
}

MODE=restore
case "${1:-}" in
  "") ;;
  --check) MODE=check ;;
  --watch) watch_over "${2:?}" "${3:?}"; exit ;;
  -h|--help) awk 'NR > 1 { if (!/^#/ || /^# shellcheck/) exit; sub(/^# ?/, ""); print }' "$0"; exit 0 ;;
  *) ex_die "unknown argument $1 (--help)" ;;
esac

ex_guard
bad=0
report() { # <text> <command...>
  local text="$1"; shift
  if "$@"; then ex_ok "$text"; else printf '  FAIL %s\n' "$text" >&2; bad=$((bad + 1)); fi
}
if [[ "$MODE" == restore ]]; then
  ex_log "Restoring the brokers"
  report "nodes schedulable, brokers on the network, replicas in sync, preferred leaders, Kafka CR Ready" xp_brokers_restore
fi

ex_log "Checking"
whole() { xp_brokers | jq -e "$XP_BK_WHOLE" >/dev/null; }
schedulable() { kubectl get nodes -o json | jq -e 'all(.items[]; .spec.unschedulable | not)' >/dev/null; }
no_cruise_control() {
  [[ -z "$(bk get kafka "$EX_KAFKA_CLUSTER" -o jsonpath='{.spec.cruiseControl}')" && -z "$(bk get kafkarebalances -l "$EX_SELECTOR" -o name)" ]]
}
report "three brokers up, no under-replicated partition, a quorum leader" whole
report "no node is cordoned" schedulable
report "the Kafka CR is Ready" xp_kafka_cr_ready
report "Cruise Control is off, and no KafkaRebalance of the lab is left" no_cruise_control
apps="$(kubectl -n "$EX_ARGOCD_NAMESPACE" get applications.argoproj.io -o json \
  | jq -c '[.items[] | {n: .metadata.name, s: "\(.status.sync.status)/\(.status.health.status)"}] | {all: length, bad: [.[] | select(.s != "Synced/Healthy") | "\(.n) \(.s)"]}')"
all_synced() { jq -e '.bad == []' <<<"$apps" >/dev/null; }
report "$(jq -r '"Argo CD: \(.all - (.bad | length)) of \(.all) Applications Synced/Healthy" + (if .bad == [] then "" else ": not " + (.bad | join(", ")) end)' <<<"$apps")" all_synced
ex_log "Other consumer groups with members: $(xp_tenant_groups | jq -r 'if . == [] then "none" else map("\(.group) (\(.members))") | join(", ") end')"
(( bad == 0 ))
