# 01-hello-agent: a declarative kagent Agent in its own namespace

**Proves:**
* **Argo CD ownership.** A kagent 1.0 Agent, its Harness, WorkerPool and worker ServiceAccount are synced from this
  repo into the application namespace `ex-01-hello-agent` under the restricted `examples` AppProject, not into
  `kagent` (platform [ADR 0008](https://github.com/archistrate/archistrate-platform/blob/main/docs/adr/0008-kagent-agents-in-application-namespaces.md)).
* **Agent → Substrate actor lifecycle.** The Agent compiles to a Substrate actor template and a golden-snapshot tag in
  atespace `ex-01-hello-agent`; each conversation (kagent session) runs as an actor `session-<id>` there, on this
  example's own gVisor worker pod. The model is the platform's shared `kagent/shared-openai`: the OpenAI key stays in
  `kagent` and Substrate's egress gateway injects it.
* **Clean teardown.** No actor, actor template, tag, worker pod, Keycloak user or labelled object survives
  `teardown.sh`.

**Layer:** user → kagent controller (Keycloak ID token from the `kagent` client, group `kagent-users`;
[IDENTITIES.md](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/IDENTITIES.md) §3 and
the kagent section). No MCP tools yet (E.2 adds the actor-JWT layers).

```mermaid
flowchart LR
  you[deploy.sh<br/>admin kubeconfig] -->|prereq/: Argo CD Role| ns[Namespace ex-01-hello-agent<br/>platform-owned agent namespace]
  you -->|kcadm| kc[Keycloak user ex-01-hello-agent<br/>group kagent-users]
  you -->|Application ex-01-hello-agent<br/>project examples| argo[Argo CD]
  argo -->|sync| rt[ServiceAccount + WorkerPool<br/>Harness + Agent hello-agent]
  rt --> ctrl[kagent controller]
  ctrl -->|actor template + golden tag| ate[(Substrate atespace<br/>ex-01-hello-agent)]
  user[verify.sh as the user<br/>invoke-agent-as.sh] -->|A2A SendMessage| ctrl
  ctrl -->|session actor on the worker pod| ate
  ate -->|egress gateway injects the key<br/>shared-openai| llm[OpenAI]
```

## Run

```bash
examples/01-hello-agent/deploy.sh     # Application + throwaway user; waits until the Agent is Ready (a few minutes)
examples/01-hello-agent/verify.sh     # positive + negative checks; each run starts one session
examples/01-hello-agent/teardown.sh   # sessions first, then the Application and the user; zero leftovers
```

Needs, beyond the [examples prerequisites](../README.md#run-one): `kubectl-ate` (platform
`scripts/prereqs/install-kubectl-ate.sh`) and `curl`. The platform must list `ex-01-hello-agent` as a kagent agent
namespace (it does since platform Step E.1a).

**The throwaway user.** `deploy.sh` creates the Keycloak user `ex-01-hello-agent` (group `kagent-users` only) with a
random password, stored only in the Secret `ex-01-hello-agent/hello-agent-user` (labelled, not synced by Argo CD).
`teardown.sh` deletes both. To talk to the agent yourself, sign in to `https://kagent.kind.archistrate.dev` as that
user, or with the platform script:

```bash
AGENT_USER_PASSWORD="$(kubectl -n ex-01-hello-agent get secret hello-agent-user -o jsonpath='{.data.password}' | base64 -d)" \
  ../archistrate-platform/scripts/kagent/invoke-agent-as.sh ex-01-hello-agent/hello-agent ex-01-hello-agent "Hi!"
```

**Your own users (manual option, for demos).** Create people and groups with the platform's
`scripts/local/identities.sh` (any user in `kagent-users` can call any Agent in a watched namespace: kagent 1.0's
authorizer is `NoopAuthorizer`). Later examples point MCP servers at their groups and roles (E.3). Sessions are
creator-scoped, so **delete your own sessions before `teardown.sh`**, in the UI or with
`../archistrate-platform/scripts/kagent/sessions-as.sh <you> delete ex-01-hello-agent/hello-agent`. A session left
behind pins the Agent's actor template and tag until kagent's idle TTL (3 days on kind) expires it, and the leftover
check fails until then.

## Why teardown deletes sessions first

kagent's runtime-revision GC (a 1-minute sweep) deletes an Agent's actor template and golden tag only when no Agent
**and no session** references them. A session also keeps its suspended actor. Only the session's creator can delete
it, so `teardown.sh` signs in as the user and deletes its sessions (platform `scripts/kagent/sessions-as.sh`, kagent
`delete_session`), then deletes the Application, then the user, and waits for the GC. The namespace and its empty
atespace stay: the platform owns them.

## Expected `verify.sh` output

```text
==> Target: kind context 'kind-archistrate' (KUBECONFIG=/home/you/.kube/config-remote)
==> Positive checks
  ok   Application ex-01-hello-agent is Synced/Healthy in project examples
  ok   ServiceAccount, WorkerPool, Harness and Agent are tracked by ex-01-hello-agent
  ok   Agent ex-01-hello-agent/hello-agent is Ready (golden snapshot taken)
  ok   a worker pod runs in ex-01-hello-agent
==> Signing in ex-01-hello-agent via the kagent client (https://iam.kind.archistrate.dev/realms/platform)
==> Port-forwarding kagent-system/kagent-controller:8083 -> 127.0.0.1:26995
==> Sent to ex-01-hello-agent/hello-agent; waiting for the reply (up to 300s, often 1-3 min)...
==> Reply after 2s
    [ex-01-hello-agent -> ex-01-hello-agent/hello-agent] TASK_STATE_COMPLETED
    Hello, nice to meet you!
  ok   ex-01-hello-agent (kagent-users) gets a reply from ex-01-hello-agent/hello-agent
  ok   Substrate actor template hello-agent-* exists in atespace ex-01-hello-agent
  ok   Substrate golden tag of hello-agent exists in atespace ex-01-hello-agent
==> Signing in ex-01-hello-agent via the kagent client (https://iam.kind.archistrate.dev/realms/platform)
==> Port-forwarding kagent-system/kagent-controller:8083 -> 127.0.0.1:34777
    session 01a291bd-238e-775f-9fab-c516307e987b -> actor session-01a291bd-238e-775f-9fab-c516307e987b
  ok   the user's session runs as a Substrate actor in atespace ex-01-hello-agent
==> Negative checks (the controller must refuse calls without a user token)
    POST /agents/ex-01-hello-agent/hello-agent without a token: HTTP 401
  ok   A2A SendMessage without a token is refused (401)
    POST /mcp without a token: HTTP 401
  ok   the session API (/mcp) without a token is refused (401)
==> All checks passed.
```

`teardown.sh` (15 s in this run; kagent's GC sweeps once a minute, so it can take a minute or two):

```text
==> Deleting ex-01-hello-agent's kagent sessions
- 01a291bd-238e-775f-9fab-c516307e987b (ex-01-hello-agent/hello-agent)
==> No sessions left for ex-01-hello-agent
==> Deleting Application ex-01-hello-agent (cascade, up to 300s)
  ok   Application ex-01-hello-agent deleted
==> Deleting prereqs: examples/01-hello-agent/prereq/
  ok   Keycloak user ex-01-hello-agent deleted
  ok   Secret ex-01-hello-agent/hello-agent-user deleted
==> Waiting for kagent's GC to delete hello-agent's Substrate objects and the worker pod (up to 300s)
==> Checking for leftovers (examples.platform.archistrate.dev/name=01-hello-agent)
  ok   zero leftovers
```
