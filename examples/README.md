# Examples

Script-deployed, Argo CD–integrated examples of agents, MCP servers, policies and identity integrations on the kind
platform (platform plan, Phase E). Each one is a portfolio piece: it proves one thing, with positive **and** negative
checks, and tears down to zero leftovers. Argo CD never auto-discovers this folder; the scripts create the
Applications.

## Catalog

| Example | Proves | Layer |
|---|---|---|
| [00-smoke](00-smoke/) | The harness itself: Argo CD syncs an example from this repo under the restricted `examples` AppProject, and the project refuses other namespaces, cluster-scoped kinds and kinds outside its whitelist | Argo CD AppProject (platform `environments/kind/bootstrap/values.yaml`) |
| [01-hello-agent](01-hello-agent/) | A declarative kagent Agent that Argo CD syncs into its own namespace, runs as Substrate actors there, answers a throwaway Keycloak user, and tears down to zero actors, templates and tags | user → kagent controller (`kagent-users`); platform ADR 0008 |
| [02-mcp-actor-jwt](02-mcp-actor-jwt/) | A Rust MCP server with a read tool and a write tool, which an Agent calls with its own identity. agentgateway checks the actor's JWT and allows only the read tool. The write, another atespace, another audience, a missing token and every way around the gateway are refused | IDENTITIES.md §7.4 layers 2–4, AUTH.md §4.5; platform ADR 0003 |
| [03-per-user-tools](03-per-user-tools/) | One Agent, two users: it forwards each user's own Keycloak token to a Rust MCP server, and agentgateway allows tools by the user's realm roles. A reader sees and calls two tools but not the write tool, a user without a role gets 403, and access follows group membership. Documents why this is token passthrough, not OAuth on-behalf-of | IDENTITIES.md §7.6 (Pattern A) |
| [04-registry](04-registry/) | An MCP server and an agent published to Agent Registry with a person's device-flow token, and a second agent that finds them through the read-only registry MCP server as itself. Readers and actors can't publish; other atespaces and callers without a token can't read; teardown unpublishes | Agent Registry README §5 and §7, AUTH.md §4.5 |
| [05-edge-exposure](05-edge-exposure/) | An MCP server and an Agent for clients outside the cluster, on the platform's edge gateway. kgateway checks the token, its audience and a realm role; users sign in at the command line (device flow). No token, a forged one, one for another application and a user without the role are refused, and so is every way around the gateway. Not on the Internet | AUTH.md §3.7, §3.10 |
| [06-egress-and-secrets](06-egress-and-secrets/) | An Agent calls one outside site with a token it never holds: Substrate's egress gateway puts it in on the way out. The token is in no environment, file or log of the sandbox. Every other site, subdomain and IP address is refused, and so are other atespaces and other Secrets | IDENTITIES.md §7.4 layer 2; platform ADR 0008 |
| [07-ambient-agent](07-ambient-agent/) | An event on a Kafka topic, or a weekly schedule, wakes an agent, at most once. Argo Events and a Rust service call it as a machine identity that may start this one agent and no other, four times a minute. Duplicates start no second run, failing calls are retried and then dead-lettered | AUTH.md §3.4, IDENTITIES.md §7.6; platform ADR 0008 decision 6, ADR 0010 |
| [08-approval-gate](08-approval-gate/) | An agent proposes, a person decides, a workflow acts. The agent's one tool submits one fixed Argo Workflow, which waits for an approver who signs in with Keycloak; silence counts as rejected. An admission policy stops forged approvals, extra parameters and other templates, also in calls that bypass the model and the tool server. The same request never acts twice | actor JWT → agentgateway → admission policy → Argo Workflows SSO (platform ADR 0011, AUTH.md §3.2) |
| [11-kafka-markets](11-kafka-markets/) | A Kafka streaming lab. A deterministic market-data generator feeds Kafka, and a web console shows and controls the lab: messages, consumer groups, deliberate crashes and their evidence. Trades continue into a Parquet lake, Spark and ClickHouse. Every component has its own identity, and the brokers refuse writes outside its ACLs and clients without a valid token. Teardown removes topics, ACLs, Keycloak clients and the RustFS bucket | Kafka OAUTHBEARER + `KafkaUser` ACLs (platform AUTH.md §4.1, §4.7); platform ADR 0010 |

## Run one

Prerequisites:
* a kind cluster from the platform's
  [quickstart](https://github.com/archistrate/archistrate-platform/blob/main/QUICKSTART.md);
* `kubectl`, `jq` and `git`;
* the archistrate-platform clone next to this one, because some helpers call its scripts;
* for the examples with an agent (`01` to `08`): kagent with an OpenAI key. Export `OPENAI_API_KEY` before
  `quickstart.sh up`, or add it later with `scripts/bootstrap/deploy-kagent.sh kind` in the platform clone. The
  agents' answers cost a little on your OpenAI account.

No GitHub token is needed. An example that needs more says so in its own README.

```bash
export KUBECONFIG=~/.kube/config_kind   # the cluster that quickstart.sh created; for a remote one, see use-cluster.sh
examples/00-smoke/deploy.sh             # idempotent; waits until Synced/Healthy
examples/00-smoke/verify.sh             # positive + negative checks
examples/00-smoke/teardown.sh           # idempotent; ends with the leftover check
```

Argo CD deploys what is **pushed**: the current branch if it exists on `origin`, otherwise `main`
(override with `EX_REVISION=<branch|tag|sha>`).

## Contract

| Script | Does |
|---|---|
| `deploy.sh` | `ex_guard`, then applies `prereq/` with your admin kubeconfig, then creates Application `ex-<NN-name>` (resources finalizer, project `examples`) syncing `manifests/` into namespace `ex-<NN-name>`, and waits for Synced/Healthy |
| `verify.sh` | Positive checks (the allowed path works) and negative checks (the forbidden tool, route, origin or kind is refused with the expected error) |
| `teardown.sh` | Deletes the Application (cascade), then the prereqs and any out-of-cluster state (Keycloak roles, registry entries), then runs `ex_leftovers` |
| `README.md` | What it proves, which AUTH.md/IDENTITIES.md layer, a diagram, the expected `verify.sh` output |

Rules:
* `_lib/guard.sh` refuses any context outside `EX_ALLOWED_CONTEXTS` (default `kind-archistrate`) or whose nodes aren't
  kind nodes.
* Every object carries `examples.platform.archistrate.dev/name=<NN-name>` (the domain comes from
  [`_lib/config.sh`](_lib/config.sh)), so [`_lib/leftovers.sh`](_lib/leftovers.sh) can prove teardown is complete.
* Namespaces are `ex-<NN-name>`. No secrets in Git: `deploy.sh` generates them.

## Pre-tenancy compromise (until platform Step E.9)

* The `examples` AppProject (platform-owned) allows only this repo as a source and `ex-*` namespaces as destinations;
  no cluster-scoped kinds; an explicit namespaced whitelist: ConfigMap, Secret, Service, ServiceAccount, Deployment,
  Job, NetworkPolicy, HTTPRoute, GRPCRoute, AgentgatewayBackend, AgentgatewayPolicy, kgateway GatewayExtension,
  TrafficPolicy, kagent Harness, Agent, ModelConfig, RemoteMCPServer, EgressPolicy, Substrate WorkerPool,
  ExternalSecret, StatefulSet, SecretStore, PodMonitor, KafkaConnect, KafkaConnector, and Argo Events' EventBus,
  EventSource and Sensor.
* Everything else is applied **imperatively** with your admin credentials by `deploy.sh` and removed by `teardown.sh`:
  the namespace and Argo CD's Role in it, `KeycloakOIDCClient`s in `keycloak` (plus [`_lib/keycloak.sh`](_lib/keycloak.sh)
  for roles, service-account grants and throwaway users), `KafkaTopic`/`KafkaUser` in `kafka`, and Agent Registry
  entries ([`_lib/registry.sh`](_lib/registry.sh)). RustFS buckets and policies are created and deleted by
  [`_lib/rustfs.sh`](_lib/rustfs.sh), because the platform's `grants.txt` is additive-only.
* **Data examples run in platform-owned application namespaces** (platform ADR 0010): the platform lists the
  namespace in each data tier it uses (Kafka listener peer and CA reader, RustFS allow-list and web identity,
  Polaris, Spark). Kafka clients run as their own Keycloak client and `KafkaUser`
  ([`_lib/kafka.sh`](_lib/kafka.sh) runs them as Jobs for checks and cleanup).
* **Agent examples run in platform-owned agent namespaces** (platform ADR 0008). kagent watches only the namespaces
  the platform lists, so the kagent tier creates `ex-<NN-name>` for each agent example (with a Substrate credential
  grant for the shared model); `deploy.sh` adds only Argo CD's Role and never deletes the namespace. The example's
  Application owns its runtime: Harness, WorkerPool, worker ServiceAccount and Agents (Agent → Harness → WorkerPool
  references are namespace-local). Their `teardown.sh` deletes the caller's kagent sessions **first** (only their
  creator can, and a session pins the Agent's Substrate actor template and tag), and the leftover check includes the
  Agent's Substrate objects ([`_lib/substrate.sh`](_lib/substrate.sh), [`_lib/kagent.sh`](_lib/kagent.sh)).
  Registering a new agent namespace is a platform PR (kagent README §3).
* HTTPRoutes in `ex-*` can attach to both the edge `archistrate-gateway` and the `agentgateway` Gateway
  (`allowedRoutes: All`).

## kind ↔ EKS

Examples are kind-only: they run on dev/prod only after Step E.9 turns them into tenant units. The EKS analogs of what
they use: `ex_guard` → no examples on EKS at all; imperative prereqs → tenant grants (Phase 1); the repo credential →
public repo or the platform's repo credential.
