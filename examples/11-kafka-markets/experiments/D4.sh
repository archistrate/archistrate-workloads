#!/usr/bin/env bash
# D4: a generator killed mid-step, transactional and idempotent.
#
# The live stream: market-sim's pod is deleted hard several times in each delivery
# mode, and the auditor counts missing and duplicated seqs on trades and quotes.
#
# Usage: experiments/D4.sh [--kills 3]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
KILLS=3
xp_options "KILLS" "$@"

xp_begin D4 "a producer killed mid-step"
xp_book "ch. 8 (idempotent producer, transactions, what they don't solve)"
xp_predict "Idempotence removes the duplicates of retries inside one producer session. It can't help a restart: the new process has a new producer id and repeats the last step, whose checkpoint wasn't written yet. In transactional mode the step's records and its checkpoint commit together, so a restart repeats nothing that was committed: 0 missing, 0 duplicates for a read_committed reader."
xp_param "Fault" "\`kubectl delete pod market-sim-0 --grace-period=0 --force\`, $KILLS times per mode, at arbitrary points of a step"
xp_param "Observer" "market-auditor (read_committed), missing and duplicate seqs per security"

totals() { xp_get /auditor/report '{since: .view.since, sim_date: .view.sim_date, missing: ([.topics[].missing] | add), duplicates: ([.topics[].duplicates] | add), records: ([.topics[].records] | add)}'; }
xp_market_day $(( KILLS * 90 + 180 ))
for mode in transactional idempotent; do
  xp_step "delivery: $mode"
  xp_set market-sim "{\"delivery\":\"$mode\"}"
  sleep 10
  before="$(totals)" || ex_die "the auditor's report is unavailable."
  for (( k = 1; k <= KILLS; k++ )); do
    uid="$(xp_pod_uid market-sim-0)"
    xp_step "$mode: kill $k"
    xp_kill_pod market-sim-0 || ex_die "deleting market-sim-0 failed."
    xp_pod_back market-sim-0 "$uid" || ex_die "market-sim-0 didn't come back."
    xp_comp_until market-sim 120 '.instances[0] | .phase == "running" and .in_sync and .age_s < 5' || ex_die "market-sim-0 doesn't produce."
    sleep $(( 6 + k )) # another point of the step each time
  done
  sleep 10
  after="$(totals)" || ex_die "the auditor's report is unavailable."
  xp_value "$mode" "$(jq -cn --argjson a "$before" --argjson b "$after" '{same_view: ($a.since == $b.since),
    missing: ($b.missing - $a.missing), duplicates: ($b.duplicates - $a.duplicates), records: ($b.records - $a.records)}')"
done

xp_jq '. as $e | "| Delivery | Records audited | Missing | Duplicates |", "|---|---|---|---|",
  (("transactional", "idempotent") as $m | $e[$m] | "| \($m) | \(.records) | \(.missing) | \(.duplicates) |")' | xp_observe

xp_check "the auditor watched all of it in one view, and records arrived" '[.transactional, .idempotent] | all(.same_view and .records > 0)' '[.transactional, .idempotent] | map(.records)'
xp_check "transactional: nothing missing, nothing twice" '.transactional | .missing == 0 and .duplicates == 0' '.transactional | {missing, duplicates}'
xp_check "idempotent: nothing missing" '.idempotent.missing == 0' '.idempotent.missing'
xp_check "idempotent: duplicates stay within the steps that were in flight (2 s of events per kill)" \
  ".idempotent.duplicates <= $KILLS * 400" ".idempotent.duplicates"

xp_why "Where is the checkpoint in each mode, and what is between it and the records when the process dies? Why does the new process's init_transactions() matter?"
xp_takeaway "enable.idempotence=true is not exactly-once across restarts; for a source with a replayable position, commit the position in the same transaction, or make the consumer deduplicate by a stable event id."
xp_finish
