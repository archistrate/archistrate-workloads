# Archistrate Workloads

Building blocks and runnable examples for
[Archistrate Platform](https://github.com/archistrate/archistrate-platform): autonomous workloads, including AI agents,
MCP servers, streaming apps and workflows. The platform repo owns the cluster: identity, data, messaging, observability
and the agent runtimes. This repo owns what runs on it.

> **Status:** start with [`examples/`](examples/README.md): ten examples that deploy, verify themselves and tear down
> again. The building-block folders are still empty; they fill up from
> Phase 2 of the [roadmap](https://github.com/archistrate/archistrate-platform/blob/main/docs/roadmap/PLAN.md) onward.

## Layout

Building blocks are organized by type, and `systems/` composes them
([platform plan §3.2](https://github.com/archistrate/archistrate-platform/blob/main/docs/roadmap/PLAN.md), D9).
Every unit is self-contained: code, deployment, governance and tests.

| Path | What |
|---|---|
| [`apps/<app>/`](apps/) | Business apps, web UIs, dashboards and APIs (`app.yaml` + `src/` + `deploy/`) |
| [`agents/<agent>/`](agents/) | kagent agents: `charter.yaml` (governance), `agent.yaml`, prompts, skills, evals |
| [`mcp/<server>/`](mcp/) | MCP servers (Rust by default), `mcp.yaml` tool inventory |
| [`harnesses/<name>/`](harnesses/) | Bring-your-own kagent harness images (adapters) |
| [`services/<svc>/`](services/) | Non-agent runtime services (agent-waker, hitl-hub, matrix-bridge) |
| [`workflows/archistrate.dev/`](workflows/) | Argo Workflows templates, Argo Events sensors and event sources |
| [`events/`](events/) | CloudEvents data schemas and Kafka topic claims |
| [`systems/<system>/`](systems/) | Compositions: which agents, MCP servers, workflows and topics form a solution |
| [`models/`](models/) | LLM routing and memory policy |
| [`libs/`](libs/) | Shared libraries (`rust/`, `go/`, `python/`) |
| [`tools/`](tools/) | Charter compiler and scaffolder CLIs |
| [`templates/`](templates/) | Unit templates for the scaffolder, harvested from `examples/` |
| [`examples/`](examples/) | Script-deployed portfolio examples (Phase E). Argo CD never auto-discovers them |
| [`docs/adr/`](docs/adr/) | Decisions for this repo |
| `Cargo.toml`, [`deny.toml`](deny.toml) | The root Rust workspace and the license allow-list of every workspace. A unit or example with its own image may be its own workspace ([ADR 0002](docs/adr/0002-workload-images.md), decision 10) |
| [`scripts/images/`](scripts/images/) | Workload images: inputs tags, digest pins, the CI check ([ADR 0002](docs/adr/0002-workload-images.md)) |

Each unit ships `kind`, `dev` and `prod` overlays (`deploy/envs/<env>/`) from its first PR, and CI renders all three,
even though only kind is deployed today (portability rule 1).

## Examples

They run on a local cluster that the platform's
[quickstart](https://github.com/archistrate/archistrate-platform/blob/main/QUICKSTART.md) creates. Both repos and their
images are public, so no GitHub token is needed.

```bash
export KUBECONFIG=~/.kube/config_kind        # the cluster that quickstart.sh created
examples/00-smoke/deploy.sh
examples/00-smoke/verify.sh
examples/00-smoke/teardown.sh
```

See [examples/README.md](examples/README.md) for the catalog and the prerequisites.

## Validate

```bash
scripts/lint.sh                 # shellcheck + yamllint
scripts/render.sh kind dev prod # render every unit and example, then kubeconform
scripts/test.sh                 # shell tests (no cluster)
scripts/rust.sh                 # every Cargo workspace: fmt, clippy, tests, licenses
```

CI runs the same checks through [.github/workflows/ci.yml](.github/workflows/ci.yml).

## License

[Apache License 2.0](LICENSE) ([ADR 0001](docs/adr/0001-license.md)). Contributions are accepted under the DCO; see
[CONTRIBUTING.md](CONTRIBUTING.md).
