#!/usr/bin/env bash
# R3: the same seed gives the same day.
#
# Three runs: seed 42 twice, seed 43 once. ex11-lab hashes each topic's content
# without the fields that say who wrote a record and when.
#
# Usage: experiments/R3.sh [--count 20000] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
COUNT=20000
xp_options "COUNT" "$@"

xp_begin R3 "a deterministic source"
xp_book "ch. 8 (idempotence and replay)"
xp_predict "Every draw comes from a stream seeded with (seed, stream, date, step), so a run is a function of its spec: the same trades, prices and seqs, however it is paced, batched or spread over partitions. Only the writer's id and ingest_time differ. Another seed gives another market."
xp_param "Runs" "$COUNT events: seed 42 at full speed into 6 partitions; seed 42 at 2,000/s into 3 partitions; seed 43"

i=0
for run in '6 {"seed":42}' '3 {"seed":42,"pace":2000,"linger_ms":5}' '6 {"seed":43}'; do
  i=$((i + 1))
  xp_topic "-$i" "${run%% *}"
  xp_step "Run $i: ${run#* } into ${run%% *} partitions"
  xp_publish "-$i" "$XP_TOPIC" "$COUNT" "${run#* }"
  xp_value "run_$i" "$(xp_audit "$XP_TOPIC")"
done
xp_jq '. as $e | "| Run | Records | Securities | Content hash |", "|---|---|---|---|",
  (range(1; 4) as $i | $e["run_\($i)"] | "| \($i) | \(.distinct) | \(.keys) | `\(.content_hash[:16])…` |")' | xp_observe

xp_check "every run is complete" "[.run_1, .run_2, .run_3] | all(.distinct == $COUNT and .duplicates == 0 and .missing == 0)" '[.run_1, .run_2, .run_3] | map(.distinct)'
xp_check "the same seed gives the same content, at another pace and in other partitions" '.run_1.content_hash == .run_2.content_hash' '[.run_1, .run_2] | map(.content_hash[:16])'
xp_check "another seed gives another" '.run_1.content_hash != .run_3.content_hash' '.run_3.content_hash[:16]'

xp_why "What would break this: a wall-clock read, thread scheduling, a changed default? How does the config hash on the state topic help?"
xp_takeaway "a replayable source with stable event ids makes every downstream check a comparison instead of an opinion; keep the wall clock out of the payload, or at least out of the identity."
xp_finish
