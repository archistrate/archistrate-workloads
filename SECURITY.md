# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem. Report it privately through GitHub's
[private vulnerability reporting](https://github.com/archistrate/archistrate-workloads/security/advisories/new)
(**Security → Report a vulnerability**). Include what is affected (unit, example, image or workflow), how to
reproduce it, and the impact you expect.

You'll get an acknowledgement within 7 days. A fix or mitigation plan follows once the issue is confirmed. Credit is
given in the advisory unless you ask otherwise.

## Supported versions

There are no releases yet. Only the `main` branch is supported, and fixes land there.

## Scope

In scope:
* Agents, MCP servers, apps, services, workflows and their manifests, charters and policies.
* Example scripts under `examples/`, including a way to make them act on a non-kind cluster or leave objects behind.
* The GitHub Actions workflows.

Out of scope:
* The platform itself. Report those issues to
  [archistrate-platform](https://github.com/archistrate/archistrate-platform/security/advisories/new).
* Vulnerabilities in upstream products (kagent, agentgateway, Argo CD, …). Report those upstream.
* The kind-only `change-me-*` placeholders used by examples. A path by which one could reach `dev`/`prod` **is** in
  scope.

## Secrets

No credential belongs in this repository. Real secrets reach clusters through External Secrets, or are passed to the
example scripts as environment variables. If you find a committed secret, report it as above.
