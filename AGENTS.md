# AGENTS.md: guide for coding agents

Archistrate Workloads holds what runs on [Archistrate Platform](https://github.com/archistrate/archistrate-platform):
agents, MCP servers, apps, services, workflows and the Phase E examples. Read [README.md](README.md) for the layout.
This file is the operating manual.

## Rules

1. **Never commit, push or merge unless the user asks.** Work on a branch named `se3/<step-or-topic>-<slug>`. `main`
   only changes through a PR that passes the `ci-ok` check ([.github/rulesets/](.github/rulesets/README.md)).
2. **Never write a secret into the repo.** No placeholder passwords either: `deploy.sh` generates
   what an example needs.
3. **Every unit ships `kind`, `dev` and `prod` overlays** from its first PR (`deploy/envs/<env>/`). Never hard-code
   kind-only values (`*.kind.archistrate.dev`, `rustfs`, `ghcr.io`) outside an env overlay. A kind-only mechanism
   needs a named EKS analog in its README.
4. **Multi-arch images only** (amd64 + arm64). The kind host is an arm64 Mac mini.
5. **Charters are governance.** `agents/*/charter.yaml` changes need the owner's review (CODEOWNERS).
6. **Platform changes go to the platform repo.** Grants, AppProjects, Keycloak realm roles and gateway allow-lists
   live there. Don't work around them here.
7. **Docs travel with the change.** A new decision gets an ADR in `docs/adr/`.

## Examples (`examples/`)

Each `examples/<NN-name>/` has `deploy.sh`, `verify.sh`, `teardown.sh`, `README.md`, `prereq/` (admin-applied) and
`manifests/` (synced by an Argo CD Application `ex-<NN-name>` in the `examples` AppProject). The scripts source
`examples/_lib/`:

| File | Provides |
|---|---|
| `config.sh` | settings (label domain, repo URL, revision, allowed contexts), logging, `ex_init` |
| `guard.sh` | `ex_guard`: refuse unless the kube context is an allow-listed kind cluster |
| `argocd.sh` | repo credential, `ex_app_apply` / `ex_app_wait` / `ex_app_delete` |
| `keycloak.sh` | kcadm in the Keycloak pod, realm roles (and their way into tokens), groups, a client's device flow and audience, service-account grants, throwaway users, the platform's realm sync |
| `oidc.sh` | sign in as a user: the browser path through an oauth2-proxy, the device flow (for a person or scripted), client credentials |
| `registry.sh` | Agent Registry publish and unpublish (checks every entry's status, not only HTTP 200), leftover check |
| `kafka.sh` | wait for `KafkaTopic`/`KafkaUser` readiness, copy the Strimzi CA, run a Kafka client Job as a given identity |
| `rustfs.sh` | an example's RustFS bucket and per-ServiceAccount policies (create, delete, leftovers) via an `rc` pod |
| `kagent.sh` | invoke an Agent, list/delete sessions and get a token as a user (platform `scripts/kagent/`), unauthenticated probe |
| `substrate.sh` | read-only `kubectl ate` as `substrate-admin` (short-lived token); an Agent's actors, templates and tags |
| `leftovers.sh` | `ex_leftovers`: no labelled object may survive teardown |

Rules: namespaces are `ex-<NN-name>`; every object carries the label `examples.platform.archistrate.dev/name=<NN-name>`
(the domain comes from `config.sh`); `deploy.sh` and `teardown.sh` are idempotent; `verify.sh` has positive **and**
negative checks; `teardown.sh` ends with the leftover check.

## Validate before you hand back

```bash
scripts/lint.sh                    # shellcheck + yamllint
scripts/render.sh kind dev prod    # render units and examples per env, then kubeconform
scripts/test.sh                    # shell tests: examples/*/tests/*_test.sh (no cluster)
scripts/rust.sh                    # every Cargo workspace: fmt, clippy, tests, license allow-list (deny.toml)
```

Images ([ADR 0002](docs/adr/0002-workload-images.md)): a unit's `images.yaml` lists each image's input paths. A push
builds them (`.github/workflows/images.yml`, native amd64 + arm64, tag `inputs-<hash>`); then
`scripts/images/pin.sh <dir>` writes the digest into `<dir>/manifests/kustomization.yaml`. Commit the pin: CI's
`images` job (`scripts/images/check.sh`) fails until it matches the inputs, and when a Dockerfile `COPY`s a path
that isn't an input.

## Live clusters

* Examples run only on kind. They respect `KUBECONFIG` (the owner uses `~/.kube/config-remote`).
* Argo CD deploys what is **pushed**: `deploy.sh` uses the current branch if it exists on `origin`, else `main`
  (override with `EX_REVISION`).
* Ask before you run a `deploy.sh` or `teardown.sh`, or otherwise mutate the cluster.
