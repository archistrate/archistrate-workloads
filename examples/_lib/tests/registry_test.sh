#!/usr/bin/env bash
# Tests of _lib/registry.sh against a stand-in registry (fake_registry.py).
set -euo pipefail
TESTS="$(cd "$(dirname "$0")" && pwd)"
TMP="$(mktemp -d)"; PID=""
trap '[[ -z "$PID" ]] || kill "$PID" 2>/dev/null; rm -rf "$TMP"' EXIT

cat >"$TMP/entries.yaml" <<'YAML'
apiVersion: ar.dev/v1alpha1
kind: MCPServer
metadata:
  name: one
---
apiVersion: ar.dev/v1alpha1
kind: Agent
metadata:
  name: two
YAML

start() { # [entry that fails]: a new, empty registry
  if [[ -n "$PID" ]]; then kill "$PID"; wait "$PID" 2>/dev/null || true; fi
  FAKE_FAIL="${1:-}" python3 "$TESTS/fake_registry.py" >"$TMP/port" & PID=$!
  for _ in $(seq 50); do [[ -s "$TMP/port" ]] && break; sleep 0.1; done
  EX_REGISTRY_URL="http://127.0.0.1:$(<"$TMP/port")"
  export EX_REGISTRY_URL ARCTL_API_TOKEN=publisher
}
# Each call runs in its own shell, because ex_die exits.
lib() { (source "$TESTS/../registry.sh"; "$@") 2>&1; }
expect() { # <description> <exit status> <regex of the whole output> <command...>
  local description="$1" want="$2" pattern="$3" out rc=0; shift 3
  out="$(lib "$@")" || rc=$?
  if [[ "$rc" == "$want" && "$out" =~ $pattern ]]; then echo "  ok   $description"; return; fi
  echo "  FAIL $description (exit $rc): $out" >&2; exit 1
}

f="$TMP/entries.yaml"
start
expect "delete of absent entries succeeds" 0 'entries deleted' ex_registry_delete "$f"
expect "apply succeeds" 0 'entries applied' ex_registry_apply "$f"
expect "leftovers lists every entry that exists" 0 \
  '^agent registry MCPServer/one \(HTTP 200\).agent registry Agent/two \(HTTP 200\)$' ex_registry_leftovers "$f"
expect "delete succeeds" 0 'entries deleted' ex_registry_delete "$f"
expect "no leftovers after delete" 0 '^$' ex_registry_leftovers "$f"
start two
expect "an entry that fails inside a 200 fails the apply" 1 'failed for: Agent/two: validation' ex_registry_apply "$f"
expect "an entry that fails inside a 200 fails the delete" 1 'failed for: Agent/two: delete: database' ex_registry_delete "$f"
# shellcheck disable=SC2031  # lib() sources registry.sh in a subshell on purpose
export ARCTL_API_TOKEN=reader
expect "a refused token names the role" 1 'HTTP 403.*agentregistry-publisher' ex_registry_apply "$f"
kill "$PID"; wait "$PID" 2>/dev/null || true; PID=""
expect "an unreachable registry leaves deletion unproven" 0 'MCPServer/one \(HTTP no answer\)' ex_registry_leftovers "$f"
