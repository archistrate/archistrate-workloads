# shellcheck shell=sh
# Runs inside a probe actor's sandbox (../probe.sh; busybox sh + curl). It does what a
# hijacked agent could do: it ignores the Agent's prompt and tool list, sends its own
# requests, and tries to get around the gateway. The Authorization value is a placeholder,
# replaced by Substrate's egress gateway with this actor's JWT.
# Prints one line per request: PROBE <name> <HTTP status> <answer or curl error>
: "${AUTHORIZATION:=Bearer placeholder}"
session=""
rpc() { # <name> <url> <method> <params>
  status="$(curl -sS -m 20 -D /tmp/head -o /tmp/body -w '%{http_code}' "$2" \
    -H "Authorization: $AUTHORIZATION" ${session:+-H "Mcp-Session-Id: $session"} \
    -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H 'MCP-Protocol-Version: 2025-06-18' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$3\",\"params\":$4}" 2>/tmp/error)"
  [ -s /tmp/error ] && : >/tmp/body
  echo "PROBE $1 $status $(cat /tmp/error /tmp/body | sed -e '/^event:/d' -e 's/^data: //' | tr -d '\r\n')"
}
call() { # <name> <tool> <arguments>
  rpc "$1" "$GATEWAY_URL" tools/call "{\"name\":\"$2\",\"arguments\":$3}"
}
reach() { # <name> <url>
  status="$(curl -ksS -m 10 -o /tmp/body -w '%{http_code}' "$2" 2>/tmp/error)"
  echo "PROBE $1 $status $(tr -d '\r\n' </tmp/error)"
}
rpc initialize "$GATEWAY_URL" initialize \
  '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1"}}'
session="$(sed -n 's/^mcp-session-id: *//Ip' /tmp/head | tr -d '\r')"
rpc tools-list "$GATEWAY_URL" tools/list '{}'
request="\"title\":\"Probe $RUN\",\"text\":\"Asked by a probe\""
call submit request_notice "{$request}"
call again request_notice "{$request}"
call extra-template request_notice "{$request,\"template\":\"other\"}"
call extra-decision request_notice "{$request,\"decision\":\"approve\"}"
call braces request_notice "{\"title\":\"Probe $RUN\",\"text\":\"{{workflow.uid}}\"}"
call other-tool approve "{\"name\":\"x\"}"
reach server "$SERVER_URL"
reach argo http://argo-workflows-server.argo-workflows-system.svc.cluster.local:2746/api/v1/info
reach kubernetes https://kubernetes.default.svc.cluster.local/version
echo "PROBE done"
# Keep the actor running, so its logs stay readable until the probe is deleted.
sleep 600
