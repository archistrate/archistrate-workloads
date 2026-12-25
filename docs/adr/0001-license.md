# 0001. License the workloads repository under Apache-2.0 with the DCO

* **Status:** Accepted
* **Date:** 2026-12-19
* **Roadmap step:** E.0 (platform plan)

## Context
Platform [ADR 0007](https://github.com/archistrate/archistrate-platform/blob/main/docs/adr/0007-licensing.md) licensed
the platform under Apache-2.0 and deferred this repository's license to its creation (Step E.0). The repository was
private until 2026-12-24 (Step 0.8c), but the license of the first public commit stays attached to that code forever, so
it is chosen now.

This repository holds the examples (portfolio pieces), and later agents, MCP servers, harness adapters, services and
the charter compiler. Most of it integrates Apache-2.0 upstreams (kagent, agentgateway, Agent Substrate, the MCP
SDKs). The options and their trade-offs are the same as in ADR 0007: Apache-2.0, MIT, MPL-2.0, AGPL-3.0 with a CLA,
or a source-available license (BSL, ELv2, FSL).

## Decision
* **Apache-2.0** for all code, configuration and docs in this repository. Copyright: Steven Englehardt.
* **Contributions: DCO** (`Signed-off-by:`), inbound = outbound Apache-2.0. No CLA.
* Same trademark policy as the platform: its `TRADEMARKS.md` covered "Archistrate" here too.
  Withdrawn on 2026-12-24 with the platform's policy (its ADR 0007); it may return in a later PR.

## Consequences
* Anyone may run, modify and sell services built on this code, the same as for the platform. Examples and templates
  are meant to be copied, so this is the point.
* Upstreams can take patches and examples without license friction.
* Product freedom comes from owning the copyright: differentiating product code can still go into a separate
  repository under another license. Outside contributions here stay Apache-2.0.
* Third-party code vendored here keeps its upstream `LICENSE`/`NOTICE`. An image that bundles non-open-source
  software (for example a harness containing a proprietary CLI) stays in a private registry, as in ADR 0007.

## References
* `LICENSE`, `NOTICE`, `CONTRIBUTING.md`
* Platform ADR 0007, platform plan D18 and Step 0.8c
