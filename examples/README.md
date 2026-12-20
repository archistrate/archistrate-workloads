# Examples

Script-deployed, Argo CD–integrated examples of agents, MCP servers, policies and identity integrations on the kind
platform (platform plan, Phase E). Each one is a portfolio piece: it proves one thing, with positive **and** negative
checks, and tears down to zero leftovers. Argo CD never auto-discovers this folder; the scripts create the
Applications.

## Catalog

| Example | Proves | Layer |
|---|---|---|
| [00-smoke](00-smoke/) | The harness itself: Argo CD syncs an example from this repo under the restricted `examples` AppProject, and the project refuses other namespaces, cluster-scoped kinds and kinds outside its whitelist | Argo CD AppProject (platform `environments/kind/bootstrap/values.yaml`) |

## Run one

Prerequisites: a kind cluster built from archistrate-platform (`kind/scripts/quickstart.sh`), selected with
`use-cluster.sh` (for example `export KUBECONFIG=~/.kube/config-remote`); `kubectl`, `jq`, `git`; and the
archistrate-platform clone next to this one (some helpers call its scripts).

```bash
export ARGOCD_WORKLOADS_REPO_TOKEN=...   # while this repo is private: fine-grained, read-only Contents on archistrate-workloads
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
* Namespaces are `ex-<NN-name>`. No secrets beyond kind `change-me-*` placeholders.

## Pre-tenancy compromise (until platform Step E.9)

* The `examples` AppProject (platform-owned) allows only this repo as a source and `ex-*` namespaces as destinations;
  no cluster-scoped kinds; an explicit namespaced whitelist: ConfigMap, Secret, Service, ServiceAccount, Deployment,
  Job, NetworkPolicy, HTTPRoute, GRPCRoute, AgentgatewayBackend, AgentgatewayPolicy, kagent Agent, ModelConfig,
  RemoteMCPServer, EgressPolicy, ExternalSecret.
* Everything else is applied **imperatively** with your admin credentials by `deploy.sh` and removed by `teardown.sh`:
  the namespace and Argo CD's Role in it, `KeycloakOIDCClient`s in `keycloak` (plus [`_lib/keycloak.sh`](_lib/keycloak.sh)
  for roles and service-account grants), `KafkaTopic`/`KafkaUser` in `kafka`, and Agent Registry entries
  ([`_lib/registry.sh`](_lib/registry.sh)).
* **kagent Agents can't run in `ex-*` namespaces yet.** The controller watches only `kagent` and `kagent-system`, and an
  Agent's Harness and WorkerPool must be in its own namespace. Until platform Step 1.4b fixes this, agent examples put
  their Agents in `kagent` with an `ex-<NN>-` name prefix (and the example label), applied by `deploy.sh`.
* HTTPRoutes in `ex-*` can attach to both the edge `archistrate-gateway` and the `agentgateway` Gateway
  (`allowedRoutes: All`).

## kind ↔ EKS

Examples are kind-only: they run on dev/prod only after Step E.9 turns them into tenant units. The EKS analogs of what
they use: `ex_guard` → no examples on EKS at all; imperative prereqs → tenant grants (Phase 1); the repo credential →
public repo or the platform's repo credential.
