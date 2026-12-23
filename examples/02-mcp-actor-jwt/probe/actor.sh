# shellcheck shell=sh
# Runs inside a probe actor's sandbox (../probe.sh; busybox sh + curl). It talks MCP to
# notes-mcp through agentgateway the way a misbehaving agent runtime would: it
# ignores which tools the Agent was given. The Authorization value is a
# placeholder, replaced by Substrate's egress gateway with this actor's JWT.
# Prints one line per request: PROBE <name> <HTTP status> <answer or curl error>
session=""
rpc() { # <name> <url> <method> <params>
  status="$(curl -sS -m 20 -D /tmp/head -o /tmp/body -w '%{http_code}' "$2" \
    -H 'Authorization: Bearer placeholder' ${session:+-H "Mcp-Session-Id: $session"} \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-06-18' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$3\",\"params\":$4}" 2>/tmp/error)"
  [ -s /tmp/error ] && : >/tmp/body
  echo "PROBE $1 $status $(cat /tmp/error /tmp/body | sed -e '/^event:/d' -e 's/^data: //' | tr -d '\r\n')"
}
rpc initialize "$GATEWAY_URL" initialize \
  '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1"}}'
session="$(sed -n 's/^mcp-session-id: *//Ip' /tmp/head | tr -d '\r')"
rpc tools-list "$GATEWAY_URL" tools/list '{}'
rpc read "$GATEWAY_URL" tools/call '{"name":"list_notes","arguments":{}}'
rpc write "$GATEWAY_URL" tools/call '{"name":"add_note","arguments":{"text":"written by a probe"}}'
rpc direct "$SERVER_URL" tools/call '{"name":"list_notes","arguments":{}}'
echo "PROBE done"
# Keep the actor running, so its logs stay readable until the probe is deleted.
sleep 600
