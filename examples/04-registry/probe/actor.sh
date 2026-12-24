# shellcheck shell=sh
# Runs inside a probe actor's sandbox (../../02-mcp-actor-jwt/probe.sh; busybox
# sh + curl). It calls the registry the way a misbehaving agent runtime would: it
# ignores which tools the Agent was given, and tries to publish. The
# Authorization value is a placeholder, replaced by Substrate's egress gateway
# with this actor's JWT, on every path of the gateway.
# Prints one line per request: PROBE <name> <HTTP status> <answer or curl error>
session=""
send() { # <name> <url> <body> [curl option...]
  name="$1"; url="$2"; body="$3"; shift 3
  status="$(curl -sS -m 20 -D /tmp/head -o /tmp/body -w '%{http_code}' "$url" \
    -H 'Authorization: Bearer placeholder' "$@" -d "$body" 2>/tmp/error)"
  [ -s /tmp/error ] && : >/tmp/body
  echo "PROBE $name $status $(cat /tmp/error /tmp/body | sed -e '/^event:/d' -e 's/^data: //' | tr -d '\r\n')"
}
rpc() { # <name> <url> <method> <params>
  send "$1" "$2" "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$3\",\"params\":$4}" \
    ${session:+-H "Mcp-Session-Id: $session"} -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' -H 'MCP-Protocol-Version: 2025-06-18'
}
rpc initialize "$GATEWAY_URL" initialize \
  '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1"}}'
session="$(sed -n 's/^mcp-session-id: *//Ip' /tmp/head | tr -d '\r')"
rpc tools-list "$GATEWAY_URL" tools/list '{}'
rpc read "$GATEWAY_URL" tools/call '{"name":"list_agents","arguments":{}}'
# dryRun: were this ever allowed, it still wouldn't change the catalog.
send publish "${GATEWAY_URL%%/mcp/*}/agentregistry/v0/apply?dryRun=true" \
  '{"apiVersion":"ar.dev/v1alpha1","kind":"MCPServer","metadata":{"name":"ex-04-registry-probe"},"spec":{"remote":{"type":"streamable-http","url":"http://probe.example"}}}' \
  -H 'Content-Type: application/yaml'
rpc direct "$SERVER_URL" tools/list '{}'
echo "PROBE done"
# Keep the actor running, so its logs stay readable until the probe is deleted.
sleep 600
