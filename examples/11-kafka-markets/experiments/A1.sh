#!/usr/bin/env bash
# A1: each console action is one Admin API call, needs one ACL, and leaves one audit record.
#
# Every admin action of the console on a scratch topic, and one that the broker
# itself would refuse, against the records of ex11.lab.audit.v1.
#
# Usage: experiments/A1.sh
# shellcheck disable=SC2015,SC2016  # `a && b || ex_die` dies if either fails; jq programs in single quotes
set -euo pipefail
# shellcheck source=framework.sh
source "$(dirname "$0")/framework.sh"
xp_options "" "$@"

xp_begin A1 "admin actions and their audit"
xp_book "ch. 5 (AdminClient), ch. 11 (ACLs, auditing)"
xp_predict "A console is a thin layer over the Admin API: create, describe, alter, grow, delete records and delete are one call each, authorized by the broker against the console's own principal, not the user's. So the console has to record who asked. Its structural rights end at ex11.scratch.*: a GitOps topic can't be deleted from here."
xp_param "Topic" "one scratch topic, 3 → 4 partitions"

AUDIT=ex11.lab.audit.v1
from="$(xp_get "/topics/$AUDIT" '.partitions[0].log_end_offset')"
TOPIC="ex11.scratch.$XP_SLUG"
xp_step "Create, alter, grow, produce, delete records, delete"
xp_topic_create "$TOPIC" 3 1 || ex_die "create failed."
xp_send PATCH "/topics/$TOPIC/configs" '{"configs":{"retention.ms":"3600000"}}' || ex_die "alter failed."
xp_send POST "/topics/$TOPIC/partitions" "{\"count\":4,\"confirm\":\"$TOPIC\"}" || ex_die "grow failed."
xp_send POST "/topics/$TOPIC/produce" '{"partition":0,"key":"k","value":"{\"n\":1}"}' || ex_die "produce failed."
xp_send POST "/topics/$TOPIC/delete-records" "{\"confirm\":\"$TOPIC\",\"partitions\":[{\"partition\":0,\"offset\":1}]}" || ex_die "delete-records failed."
xp_topic_delete "$TOPIC" || ex_die "delete failed."
xp_step "Try to delete $XP_TRADES"
refused=false
xp_topic_delete "$XP_TRADES" 2>/dev/null || refused=true
xp_value refused "$refused"
xp_value still_there "$(xp_get "/topics/$XP_TRADES" '.partitions | length')"
sleep 2
xp_value audit "$(xp_get "/topics/$AUDIT/messages?partition=0&offset=$from&limit=200" "[.records[].value.data
  | select(.target | contains(\"$TOPIC\") or contains(\"$XP_TRADES\")) | {action, target, result, username}]")"

{
  echo "| Console action | Admin API call | ACL on the topic | Audited as |"
  echo "|---|---|---|---|"
  while IFS='|' read -r action call acl; do
    echo "| $action | $call | $acl | $(xp_jq "[.audit[] | select(.action == \"$action\") | .result] | join(\", \")") |"
  done <<'E'
create-topic|CreateTopics|Create
alter-configs|IncrementalAlterConfigs|AlterConfigs
add-partitions|CreatePartitions|Alter
produce|Produce (not an admin call)|Write
delete-records|DeleteRecords|Delete
delete-topic|DeleteTopics|Delete
E
} | xp_observe

xp_check "each action left exactly one record, with its result" \
  "[.audit[] | select(.target | contains(\"$TOPIC\"))] | (map(.action) | sort) == [\"add-partitions\", \"alter-configs\", \"create-topic\", \"delete-records\", \"delete-topic\", \"produce\"] and all(.result == \"ok\")" \
  '.audit | map("\(.action):\(.result)") | join(" ")'
xp_check "the record names the user, not the console's principal" '[.audit[].username] | unique | length == 1 and (.[0] | endswith("admin"))' '[.audit[].username] | unique'
xp_check "deleting a GitOps topic is refused, and that is audited too" ".refused and .still_there == 6 and any(.audit[]; .action == \"delete-topic\" and .result != \"ok\")" \
  '[.audit[] | select(.result != "ok") | "\(.action):\(.result)"]'

xp_why "The broker authorizes the console's principal. What does that mean for a user who may do less than the console?"
xp_takeaway "a tool with admin rights needs its own authorization and its own audit trail; keep its broker ACLs as narrow as its purpose (a prefix), so a bug can't exceed them."
xp_finish
