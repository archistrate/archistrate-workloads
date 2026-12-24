# 05-edge-exposure: an MCP server and an agent for clients outside the cluster

The other examples stay inside the cluster. Here, someone at a laptop calls an MCP server and an agent over HTTPS,
with a token they got by signing in from the command line. The platform's edge gateway decides who gets in.

**Proves** (platform [AUTH.md](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)
§3.7 for the MCP server, §3.10 for the agent):

| Where | What it checks | `verify.sh` shows |
|---|---|---|
| [edge.yaml](manifests/edge.yaml) `GatewayExtension` | signature, issuer, expiry | no token, a forged one, one in the URL: 401 |
| [edge.yaml](manifests/edge.yaml) `GatewayExtension` | the token was issued **for this example** | Alice's own token for the kagent UI: 403 |
| [edge.yaml](manifests/edge.yaml) `TrafficPolicy` | the example's realm role | Bob, who may use every agent in the kagent UI: 403 |
| [edge.yaml](manifests/edge.yaml) `HTTPRoute` | two exact paths, HTTPS only | another agent, the agent card, plain HTTP: 404 |
| [edge-mcp.yaml](manifests/edge-mcp.yaml) NetworkPolicy, and kagent's (platform) | only a gateway may connect | a pod with a forged token times out |
| `edge-agents.yaml` (platform), at agentgateway | audience and role once more | a call that skips the edge: 401 or 403 |

```mermaid
flowchart LR
  user[alice<br/>command line] -->|1. device sign-in| kc[Keycloak]
  user -->|2. HTTPS + token| edge
  subgraph cluster
    edge[kgateway<br/>signature, issuer, audience<br/>realm role]
    edge -->|/mcp<br/>x-caller-sub, x-caller-name<br/>no token| srv[edge-mcp<br/>whoami, read_notice]
    edge -->|POST /agents/…/edge-agent<br/>+ token| gw[agentgateway<br/>audience and role again<br/>rate limit]
    gw -->|+ token| ctrl[kagent controller<br/>verifies nothing itself]
    ctrl --> actor[edge-agent]
  end
```

## Run

```bash
examples/05-edge-exposure/deploy.sh     # client, Application, realm role and group, two throwaway users
examples/05-edge-exposure/verify.sh     # positive + negative checks
examples/05-edge-exposure/teardown.sh   # sessions first, then everything else; zero leftovers
```

Needs, beyond the [examples prerequisites](../README.md#run-one): `kubectl-ate` (platform
`scripts/prereqs/install-kubectl-ate.sh`, for the teardown), `curl`, and `ex-05-edge.kind.archistrate.dev` in your hosts
block (platform `kind/scripts/use-cluster.sh` writes it). The platform must own the namespace `ex-05-edge-exposure` and
the grants and route in `kagent/manifests/edge-agents.yaml` (kagent README, "Agents that people reach from outside"),
and its `examples` AppProject must allow kgateway's `GatewayExtension` and `TrafficPolicy`.

## Try it as yourself

Add your Keycloak user to the group `ex-05-edge-exposure-users`. Then:

```bash
TOKEN="$(examples/05-edge-exposure/token.sh)"     # shows a URL: open it, sign in, approve
curl https://ex-05-edge.kind.archistrate.dev/mcp -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"whoami","arguments":{}}}'
curl https://ex-05-edge.kind.archistrate.dev/agents/ex-05-edge-exposure/edge-agent -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H 'A2A-Version: 1.0' \
  -d '{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"m-1","role":"ROLE_USER","parts":[{"text":"What is your code phrase?"}]}}}'
```

A token lives for 5 minutes. An MCP client that takes a fixed `Authorization` header works the same way. One that
discovers the sign-in itself (OAuth protected-resource metadata) doesn't: the edge publishes no such metadata.
Teardown can't delete your own sessions with the agent, so delete those in the kagent UI first.

## Why it is built this way

* **The audience is what makes the token this example's.** Every client of the realm gets tokens with the same issuer
  and the same roles. Without the audience, any application that sees Alice's token could use it here. Only the client
  `ex-05-edge-exposure-cli` puts `ex-05-edge-exposure` into its tokens. `deploy.sh` adds that mapper and the device
  flow with kcadm, because the Keycloak operator can't express either.
* **kgateway in front, agentgateway behind it for the agent.** kgateway owns the public address, the certificate and
  the ports. kagent's controller believes any token without verifying it, so its NetworkPolicy admits agentgateway and
  not the edge. The platform owns that last hop, for this one agent.
* **The MCP server is read-only.** kgateway admits a user to the whole route; it can't tell one tool from another. A
  server with tools for different roles belongs behind agentgateway as well, with rules per tool
  ([03-per-user-tools](../03-per-user-tools/)).
* **The server never sees the token.** It gets the verified user in two headers, which kgateway removes from every
  request before it sets them.
* **A user of the edge needs no `kagent-user`.** That role opens every agent. This edge opens one.
* **Policies sync before routes.** A route without its `TrafficPolicy` would be open.

## Not on the Internet

"Outside" means outside the cluster: `*.kind.archistrate.dev` resolves to a private address. The platform's Cloudflare
tunnel publishes only the hostnames configured in Cloudflare, and enters the gateway through the plain-HTTP listener,
where this example has no route. `verify.sh` checks both the listener and the public DNS answer.

Before a real exposure, add what is missing here: a rate limit at the edge (the agent's is at agentgateway, for all
callers together; the MCP server has none), and alerts on refused requests.

## Expected `verify.sh` output

```text
==> Setup
  ok   Application ex-05-edge-exposure is Synced/Healthy in project examples
  ok   both gateways accepted every route and policy
    alice: {"preferred_username":"ex-05-edge-exposure-alice","azp":"ex-05-edge-exposure-cli","aud":"ex-05-edge-expo…
    bob: {"preferred_username":"ex-05-edge-exposure-bob","azp":"ex-05-edge-exposure-cli","aud":"ex-05-edge-exposure…
    kagent: {"preferred_username":"ex-05-edge-exposure-alice","azp":"kagent","aud":"kagent","groups":["ex-05-edge-e…
  ok   the tokens differ in one thing each: bob has no edge role, the kagent token another audience
==> alice, from outside, through the edge gateway
    alice <edge>/mcp: 200 {"result":{"tools":[{"name":"read_notice","description":"Read the notice this server show…
  ok   she sees the MCP server's tools
    alice <edge>/mcp: 200 {"result":{"content":[{"type":"text","text":"This notice is served by pod edge-mcp-fff659…
  ok   she reads what only the server knows
    alice <edge>/mcp: 200 {"result":{"content":[{"type":"text","text":"You are ex-05-edge-exposure-alice (subject 5…
  ok   she can't pose as someone else: the gateway overwrites the user headers
    alice <edge>/agents/<this one>: 200 {"result": {"task": {"id": "t", "status": {"state": "TASK_STATE_COMPLETED"}…
  ok   she gets an answer from the Agent
  ok   the conversation belongs to her, not to a shared account
==> Refused at the edge, on both endpoints
    nobody <edge>/mcp: 401 Jwt is missing
    nobody <edge>/agents/<this one>: 401 Jwt is missing
  ok   no token (401)
    forged <edge>/mcp: 401 Jwt verification fails
    forged <edge>/agents/<this one>: 401 Jwt verification fails
  ok   a forged token (401)
    kagent <edge>/mcp: 403 Audiences in Jwt are not allowed
    kagent <edge>/agents/<this one>: 403 Audiences in Jwt are not allowed
  ok   alice's token for another audience (403)
    bob <edge>/mcp: 403 RBAC: access denied
    bob <edge>/agents/<this one>: 403 RBAC: access denied
  ok   bob, who may use kagent but has no edge role (403)
    nobody <edge>/mcp?...: 401 Jwt is missing
  ok   a token in the URL isn't even read (401)
    alice <edge>/agents/ex-01-hello-agent/hello-agent: 404
    alice <edge>/agents/<this one>/.well-known/agent-card.json: 404
    alice <edge>/api/agents: 404
    alice <edge>/mcp/agentregistry: 404
  ok   every other path, even for alice (404)
==> No way around the edge gateway
    PROBE server 000 curl exit 28
    PROBE controller 000 curl exit 28
  ok   a pod can't reach the MCP server or kagent's controller directly
    nobody <agentgateway>/agents/<this one>: 401 authentication failed
  ok   agentgateway asks for a token itself (401)
    kagent <agentgateway>/agents/<this one>: 401 authentication failed
  ok   and for the audience (401)
    bob <agentgateway>/agents/<this one>: 403 authorization failed
  ok   and for the role (403)
  ok   only alice's calls reached the server, without her token
  ok   none of the refused calls started a conversation
==> Not on the Internet
    nobody <edge>/mcp: 404
    nobody <edge>/agents/<this one>: 404
  ok   no plain-HTTP route, the only listener the Cloudflare tunnel uses (404)
    public DNS, A: ["192.168.1.47"]
    public DNS, AAAA: []
  ok   public DNS has no public address for <edge>
==> All checks passed.
```

(From a run with a stand-in for kagent's controller; the platform scripts' sign-in lines are left out.)

## kind ↔ EKS

Nothing here is kind-only except the hostname, the image registry, the worker image's mirror and the issuer. On EKS,
the edge gateway sits behind a load balancer with a public certificate, users come from the corporate identity provider
behind Keycloak, and tenant grants (platform Phase 1) replace the admin-applied prereqs and the kcadm calls.
