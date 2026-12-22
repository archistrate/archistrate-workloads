#!/usr/bin/env bash
# S4: a compacted topic: the latest value per key, tombstones, and the active segment.
#
# ex11-lab creates a compacted topic of its own with 5-second segments, writes 50
# versions of 20 keys, deletes 5 keys, and watches the log cleaner.
#
# Usage: experiments/S4.sh [--segment-ms 5000] [--within 420] [--keep]
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
SEGMENT_MS=5000 WITHIN=420
xp_options "SEGMENT_MS WITHIN" "$@"

xp_begin S4 "a compacted topic"
xp_book "ch. 6 (compaction, tombstones, segments)"
xp_predict "Compaction keeps the last record of each key and leaves the offsets alone. It works on closed segments only: the three newest versions of one key sit in the active segment and all stay. A tombstone deletes its key's older records in the first pass and disappears itself in a later one, after delete.retention.ms, so that a slow reader still learns of the delete."
xp_param "Topic" "1 partition, \`cleanup.policy=compact\`, \`segment.ms\` $SEGMENT_MS, \`min.cleanable.dirty.ratio\` 0.01, \`delete.retention.ms\` 1000"
xp_param "Records" "20 keys × 50 versions, 5 tombstones, then 3 more versions of one key in a new segment"

TOPIC="ex11.scratch.$XP_SLUG"
(( XP_KEEP )) || xp_defer xp_topic_delete "$TOPIC"
xp_step "Create $TOPIC, fill it and watch the cleaner"
xp_value c "$(xp_lab lab compaction --topic "$TOPIC" --segment-ms "$SEGMENT_MS" --within "$WITHIN")" || ex_die "the compaction job failed."
xp_step "Done"

xp_jq '.c as $c | "\($c.written) records written.", "", "| | Records in the log | Live keys | Superseded | Tombstones |", "|---|---|---|---|---|",
  (["before", "As written"], ["compacted", "First pass, after \($c.compacted_after_s | round) s"], ["tombstones_gone", "Later pass, after \($c.tombstones_gone_after_s | round) s"]
   | . as [$k, $name] | $c[$k] | "| \($name) | \(.records) | \(.keys_with_a_value) | \(.stale) | \(.tombstones) |")' | xp_observe

xp_check "the cleaner removes every superseded value in the closed segments" '.c.before.stale > 0 and .c.compacted.stale == 0' '.c | "\(.before.stale) → \(.compacted.stale)"'
xp_check "the latest value of every key is still there" '.c.compacted.latest_kept and .c.tombstones_gone.latest_kept' '.c.compacted.keys_with_a_value'
xp_check "the active segment isn't compacted: one key still has several records" '.c.compacted.hot_key_records >= .c.written_again_in_the_active_segment' '.c.compacted.hot_key_records'
xp_check "tombstones outlive the first pass, then go too, and with them the deleted keys" \
  '.c.compacted.tombstones > 0 and .c.tombstones_gone.tombstones == 0 and .c.tombstones_gone.keys_with_a_value == .c.keys - .c.deleted_keys' '.c | "\(.compacted.tombstones) → \(.tombstones_gone.tombstones)"'

xp_why "Why must a consumer of a compacted topic still handle several values per key? What happens to one that is offline for longer than delete.retention.ms?"
xp_takeaway "a compacted topic is a table with a delay: size segment.ms and the dirty ratio for how fast it should shrink, and delete.retention.ms for the slowest reader."
xp_finish
