#!/usr/bin/env bash
# Tests of the checks in checks.sh that judge an answer. No cluster needed.
set -euo pipefail
cd "$(dirname "$0")/.."
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
# shellcheck source=../lib.sh
source ./lib.sh
# shellcheck source=../checks.sh
source ./checks.sh

expect() { # <description> <0: passes, 1: fails> <command...>
  local description="$1" want="$2" rc=0; shift 2
  "$@" 2>/dev/null || rc=1
  if [[ "$rc" == "$want" ]]; then echo "  ok   $description"; return; fi
  echo "  FAIL $description (got $rc)" >&2; exit 1
}
dns() { private_only <<<"$1"; }

expect "a private address is not public" 0 dns '{"Status":0,"Answer":[{"type":1,"data":"192.168.1.47"}]}'
expect "no such name is not public" 0 dns '{"Status":3}'
expect "a public address is" 1 dns '{"Status":0,"Answer":[{"type":1,"data":"104.21.5.9"}]}'
expect "one public address among private ones is" 1 dns '{"Status":0,"Answer":[{"type":1,"data":"10.0.0.1"},{"type":1,"data":"172.32.0.1"}]}'
expect "a public IPv6 address behind a CNAME is" 1 dns '{"Status":0,"Answer":[{"type":5,"data":"10.example."},{"type":28,"data":"2606:4700::1"}]}'
expect "a failed lookup proves nothing" 1 dns '{"Status":2}'
expect "neither does an answer that isn't JSON" 1 dns '<html>'

# What the gateway sends back, in place of a request.
reply=""
request() { printf '%s\n' "$reply"; }
reply='403 RBAC: access denied'
expect "a refusal counts for the expected reason" 0 refused '^403 .*RBAC: access denied' bob
expect "but not for another one" 1 refused '^403 .*Audiences in Jwt' bob
reply='200 {"result":{"task":{"status":{"state":"TASK_STATE_COMPLETED"},"artifacts":[{"parts":[{"text":"It is lantern."}]}]}}}'
expect "the Agent's answer is found in the artifacts" 0 agent_says lantern alice q
expect "an answer without the phrase fails" 1 agent_says harbor alice q
reply='200 {"result":{"task":{"status":{"state":"TASK_STATE_FAILED"},"artifacts":[{"parts":[{"text":"lantern"}]}]}}}'
expect "a failed task fails, whatever it says" 1 agent_says lantern alice q
reply='200 {"error":{"code":-32603,"message":"lantern"}}'
expect "a JSON-RPC error fails" 1 agent_says lantern alice q
