#!/usr/bin/env bash
# Run the experiments one after the other and print what held.
#
# Usage: experiments/run-all.sh [<theme or id>...]
#   themes: groups delivery replay backpressure state admin (default: all of these),
#           pipelines (A3: needs ClickHouse and Kafka Connect), brokers
#   e.g. run-all.sh groups B2 S4
#        EX11_DISRUPTIVE=1 run-all.sh brokers
#
# The default stays inside the example (DESIGN §11). The theme brokers (D1, D2, O1, O2,
# O4) stops brokers of the shared cluster: only when asked for by name, only with
# EX11_DISRUPTIVE=1, and nobody else should need Kafka meanwhile (about 30 minutes); it
# ends with restore-brokers.sh --check. The live experiments wait for a simulated day
# with enough time left. A failed experiment doesn't stop the rest: each one restores
# what it changed. The last lines show how long each took.
set -uo pipefail
cd "$(dirname "$0")" || exit

declare -A THEMES=(
  [groups]="G1 G2 G3 G4 G5 G6 G7 G8"
  [delivery]="D3 D4 D5 D6"
  [replay]="R1 R2 R3 R4"
  [backpressure]="B1 B2 B3 B4 B5 B6 B7"
  [state]="S1 S2 S3 S4"
  [admin]="A1 A2 O3"
  [pipelines]="A3"
  [brokers]="O4 O1 D1 D2 O2"
)
ORDER=(groups delivery replay backpressure state admin)

case "${1:-}" in -h|--help) awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$(basename "$0")"; exit 0 ;; esac
ids=()
for want in "${@:-all}"; do
  if [[ "$want" == all ]]; then
    for t in "${ORDER[@]}"; do read -r -a more <<<"${THEMES[$t]}"; ids+=("${more[@]}"); done
  elif [[ -n "${THEMES[$want]:-}" ]]; then
    read -r -a more <<<"${THEMES[$want]}"; ids+=("${more[@]}")
  elif [[ -x "$want.sh" && "$want" =~ ^[A-Z][0-9]$ ]]; then
    ids+=("$want")
  else
    printf 'Error: %s is neither a theme (%s pipelines brokers) nor an experiment.\n' "$want" "${ORDER[*]}" >&2; exit 2
  fi
done
stops_brokers() { [[ " ${THEMES[brokers]} " == *" $1 "* ]]; }
disruptive=0
for id in "${ids[@]}"; do if stops_brokers "$id"; then disruptive=1; fi; done
if (( disruptive )) && [[ "${EX11_DISRUPTIVE:-}" != 1 ]]; then
  printf 'Error: %s stop brokers of the shared Kafka cluster: set EX11_DISRUPTIVE=1.\n' "${THEMES[brokers]}" >&2; exit 2
fi

rows=() failed=0 cluster=0
for id in "${ids[@]}"; do
  printf '\n######## %s\n' "$id" >&2
  start=$SECONDS
  if "./$id.sh"; then verdict=held; else verdict="DID NOT HOLD"; failed=$((failed + 1)); fi
  rows+=("$(printf '%-4s %-13s %4d s' "$id" "$verdict" $((SECONDS - start)))")
done
if (( disruptive )); then
  printf '\n######## the shared cluster afterwards\n' >&2
  ./restore-brokers.sh --check || cluster=1
fi
printf '\n%s\n' "${rows[@]}"
printf '%d of %d held\n' $(( ${#ids[@]} - failed )) "${#ids[@]}"
(( cluster == 0 )) || printf 'The shared cluster is not as it should be: see its check above.\n'
(( failed == 0 && cluster == 0 ))
