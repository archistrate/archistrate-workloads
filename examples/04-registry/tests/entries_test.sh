#!/usr/bin/env bash
# What this example publishes must describe 02-mcp-actor-jwt as it really is, and
# the discovering agent must not know the answers beforehand.
set -euo pipefail
cd "$(dirname "$0")/.."
ENTRIES=registry/entries.yaml NOTES=../02-mcp-actor-jwt/manifests/agent.yaml AGENT=manifests/agent.yaml

entry() { yq -N -r "select(.kind == \"$1\") | $2" "$ENTRIES"; }
notes() { yq -N -r "select(.kind == \"$1\") | $2" "$NOTES"; }
same() { # <description> <a> <b>
  [[ -n "$2" && "$2" == "$3" ]] || { echo "  FAIL $1: '$2' != '$3'" >&2; exit 1; }
  echo "  ok   $1"
}
mentions() { # <description> <text> <word...>
  local description="$1" text="$2" word; shift 2
  for word in "$@"; do
    [[ -n "$word" && "$text" == *"$word"* ]] || { echo "  FAIL $description: '$word' is missing" >&2; exit 1; }
  done
  echo "  ok   $description"
}

same "the MCP server entry has the URL example 02 serves" \
  "$(entry MCPServer .spec.remote.url)" "$(notes RemoteMCPServer .spec.url)"
mentions "its description names the audience and the tools" "$(entry MCPServer .spec.description)" \
  "$(notes RemoteMCPServer '.spec.actorJwt.audiences[0]')" "$(notes Agent '.spec.template.inline.tools[0].mcp.tools[0]')"
mentions "the agent entry names the Agent of example 02" "$(entry Agent .spec.description)" \
  "ex-02-mcp-actor-jwt/$(notes Agent .metadata.name)"
same "the agent entry references the MCP server entry" \
  "$(entry Agent '.spec.mcpServers[0].name')" "$(entry MCPServer .metadata.name)"
same "every entry carries this example's label" \
  "$(yq -N -r '.metadata.labels["examples.platform.archistrate.dev/name"]' "$ENTRIES" | sort -u)" 04-registry

while read -r _ name; do
  ! grep -qF "$name" "$AGENT" || { echo "  FAIL $AGENT names entry $name, so an answer proves no lookup" >&2; exit 1; }
done < <(yq -N -r '[.kind, .metadata.name] | join(" ")' "$ENTRIES")
echo "  ok   the discovering agent's definition names no entry"
