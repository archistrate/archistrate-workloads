# 04-registry: publish to Agent Registry, discover from an agent

An MCP server and an agent are published to the platform's catalog, Agent Registry. A second agent, which knows
nothing about them, finds them there: it reads the catalog through the registry's read-only MCP server, **as itself**.
Teardown unpublishes them.

What is published is [02-mcp-actor-jwt](../02-mcp-actor-jwt/): its server `notes-mcp` and its agent `notes-agent`
([registry/entries.yaml](registry/entries.yaml)). An entry is a description, so example 02 doesn't have to be running.

**Proves** (platform [Agent Registry README §5 and §7](https://github.com/archistrate/archistrate-platform/blob/main/platforms/agentregistry/README.md)
and [AUTH.md §4.5](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)):

| Who | Identity | May | May not |
|---|---|---|---|
| You, a publisher | Keycloak, device flow, role `agentregistry-publisher` | publish and unpublish | |
| A reader (the throwaway user) | Keycloak, browser sign-in, role `agentregistry-user` | read the catalog | publish or unpublish: 403 |
| `catalog-agent` | its Substrate actor JWT, atespace `ex-04-registry` | read through the registry MCP server | publish: 401, the REST API takes Keycloak tokens only |
| An actor of another atespace | its own actor JWT | nothing | 403 |
| A pod without a token | none | nothing | 401 at the gateway; the server itself times out (NetworkPolicy) |

```mermaid
flowchart LR
  you[you: publisher] -->|"deploy.sh: POST /v0/apply<br/>teardown.sh: DELETE /v0/apply"| edge[edge + oauth2-proxy]
  reader[reader] -->|GET| edge
  edge -->|user's token| gw[agentgateway<br/>role per HTTP method<br/>atespace list, read-only tools]
  user[user] -->|A2A| ctrl[kagent controller] --> actor
  subgraph ns [namespace and atespace ex-04-registry]
    actor[catalog-agent<br/>session actor, gVisor]
  end
  actor -->|placeholder| egress[Substrate egress gateway<br/>injects the actor JWT] --> gw
  gw -->|REST| reg[(Agent Registry)]
  gw -->|MCP: list and get| reg
```

**Finding is not using.** The entry tells `catalog-agent` where `notes-mcp` is, but example 02's route admits only
actors of its own atespace. The catalog grants nothing.

## Run

```bash
examples/04-registry/deploy.sh     # asks you to sign in, publishes, then deploys the discovering agent
examples/04-registry/verify.sh     # positive + negative checks (about a minute); no sign-in
examples/04-registry/teardown.sh   # asks you to sign in, unpublishes, then removes everything; zero leftovers
```

* **Sign-in:** `deploy.sh` and `teardown.sh` print a link and a code (the platform's
  `scripts/agentregistry/agentregistry-token.sh`). Sign in as a user in group `agentregistry-admins`. The prompt comes
  first, and nothing else changes if you may not publish. A token lives 5 minutes. To skip the prompt, export a fresh
  one as `ARCTL_API_TOKEN`.
* **Needs**, beyond the [examples prerequisites](../README.md#run-one): `kubectl-ate` (platform
  `scripts/prereqs/install-kubectl-ate.sh`), `curl` and `yq` (v4). `curl` must trust the edge certificate (platform
  `use-cluster.sh trust-ca`).
* **Platform grants:** the namespace `ex-04-registry` as a kagent agent namespace (kagent README §3), and its atespace
  in policy `agentregistry-mcp-actors` (Agent Registry README §7). `deploy.sh` checks both.
* The throwaway user works as in [01-hello-agent](../01-hello-agent/README.md#run), with group `agentregistry-users`
  added. It can't publish.

## Good to know

* `/v0/apply` answers **200 even when an entry fails**; each entry has its own status.
  [`_lib/registry.sh`](../_lib/registry.sh) checks every one.
* The registry's `search` matches entry **names** only. `catalog-agent` is told to list everything and read the
  descriptions, so write descriptions that say what an entry can do and who may call it.
* An MCP server entry has either a `remote` (this one) or a `source`, never both.
* The actor's attempt to publish gets the answer `JWT token required`, although it did send its token. The gateway's log
  has the real reason: `token uses the unknown key`, because Keycloak didn't sign it.
* The negative checks use the [probe actors of 02-mcp-actor-jwt](../02-mcp-actor-jwt/README.md#why-the-negative-checks-use-probe-actors)
  with this example's own [script](probe/actor.sh). The attempts to publish use `dryRun`, so even a missing control
  wouldn't change the catalog.
* `tests/entries_test.sh` (run by `scripts/test.sh`) keeps the entries in step with example 02.

## Expected `verify.sh` output

```text
==> Argo CD
  ok   Application ex-04-registry is Synced/Healthy in project examples
  ok   the Agent and its MCP server are tracked by ex-04-registry
==> The registry, read by ex-04-registry (agentregistry-user, not a publisher)
  ok   the user signs in at https://agentregistry.kind.archistrate.dev
    MCPServer ex-02-notes-mcp: 200
    Agent ex-02-notes-agent: 200
  ok   both entries are published as written in registry/entries.yaml
    POST /v0/apply: 403 authorization failed
  ok   the user may not publish (403)
    DELETE /v0/apply: 403 authorization failed
  ok   the user may not unpublish (403)
==> The discovering agent
  ok   Agent ex-04-registry/catalog-agent is Ready (golden snapshot taken)
    [ex-04-registry -> ex-04-registry/catalog-agent] TASK_STATE_COMPLETED
    ex-02-notes-agent uses ex-02-notes-mcp at http://agentgateway…:8080/mcp/actors/ex-02-notes …
  ok   it finds both entries and the server's URL in the registry
    jwt.sub=actor/ex-04-registry/session-01a2a505-aa48-7cfa-be82-cdd086713845 gen_ai.tool.name=list_agents
    jwt.sub=actor/ex-04-registry/session-01a2a505-aa48-7cfa-be82-cdd086713845 gen_ai.tool.name=list_servers
  ok   it read the registry as itself (its session's actor)
==> An actor of atespace ex-04-registry that ignores the Agent's tool list
  ok   the probe ran
    read: 200 {"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"count\":1,\"ite…
  ok   it may read: list_agents answers
    get_agent get_deployment get_model get_plugin get_prompt get_runtime get_server get_skill list_a…
  ok   the registry MCP server offers it only tools that read
    publish: 401 {"error":"unauthorized","error_description":"JWT token required"}
  ok   it can't publish: the REST API refuses an actor's token (401)
    direct: 000 curl: (6) Could not resolve host: agentregistry.agentregistry.svc.cluster.local
  ok   the server itself is out of the sandbox's reach
==> Callers the platform didn't list
  ok   the probe ran as an actor of atespace ex-04-registry-other
    initialize: 403 authorization failed
    tools-list: 403 authorization failed
    read: 403 authorization failed
  ok   another atespace is refused (403)
  ok   the probe pod ran
    gateway: 401 curl exit 0
  ok   no token is refused (401)
    server: 000 curl exit 28
  ok   NetworkPolicy: a direct call to the server times out
==> All checks passed.
```

(Shortened. The agent's answer is only an example: the model words it differently each time.)

## kind ↔ EKS

Nothing here is kind-only except the worker image's mirror and the registry's host name. On EKS, CI would publish with
a service account that has `agentregistry-publisher`, instead of a person.
