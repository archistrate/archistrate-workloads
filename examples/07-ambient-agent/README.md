# 07-ambient-agent: an agent that an event wakes, at most once

An alert lands on a Kafka topic, and an agent triages it. No person is involved: Argo Events reads the topic, a small
Rust service (the `waker`) calls the agent as its own Keycloak client, and agentgateway decides which agent that client
may start and how often. Every run costs LLM tokens, so a duplicate starts no second run, a retry never pays twice, and
what fails for good ends up in a dead-letter topic with the reason.

This is part **a** of platform Step E.7. Part b adds a scheduled run of the same agent.

**Proves** (platform [AUTH.md §3.4](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)
and [IDENTITIES.md §7.6](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/IDENTITIES.md)):
a machine can start **one** kagent Agent without the role that opens all of them.

```mermaid
flowchart LR
  P[producer] --> T[(ex07.alerts.v1)]
  subgraph ns["namespace ex-07-ambient-agent"]
    ES[EventSource] --> B[(EventBus)] --> S[Sensor]
    S -- "/wake" --> W[waker]
    S -- "/dead-letter<br/>tries used up" --> W
    A[triage-agent<br/>Substrate actor]
  end
  T --> ES
  W -- "own Keycloak token" --> G{{"agentgateway<br/>one client, one agent,<br/>4/min and 20/h"}}
  G --> K[kagent controller] --> A
  W --> D[(ex07.alerts.v1.dlq)]
```

## Who may do what

| Identity (Keycloak client = `KafkaUser`) | May | May not |
|---|---|---|
| `…-events` (EventSource) | read `ex07.alerts.v1` | write to any topic, start the agent |
| `…-waker` | start `triage-agent`, write to `ex07.alerts.v1.dlq` | start another agent, use kagent's API, read or write alerts |
| `…-lab` (`verify.sh`) | write alerts, read dead letters | start the agent |

* **The route is the platform's** (its `kagent/manifests/agent-callers.yaml`, ADR 0008 decision 6), not this
  example's. kagent lets every accepted caller start every agent, so whoever owns the route decides.
* **Only the Sensor's pod can reach the waker** (NetworkPolicy). The waker has no login of its own.
* **People with `kagent-user` can start this agent too.** kagent can't prevent that.
* **Whoever may write to the topic chooses the text the agent reads.** The prompt declares it data. That is not a
  security boundary; this agent can only answer. An agent that acts on its answer needs an approval (08-approval-gate).

## Duplicates, failures and cost

| What happens | What the pipeline does | Agent runs |
|---|---|---|
| The producer sends the event twice, or the EventSource or Sensor delivers it again | The A2A message id is a hash of the CloudEvent's `source` and `id`. kagent answers a repeat with the first run's task | 1 |
| The call fails, times out, or gets a 429 | The waker answers 503; the Sensor tries three more times within about 2.5 minutes, with the same message id | at most 1 |
| All four tries fail | The Sensor hands the event to `/dead-letter`; the letter names the last failure | at most 1 |
| The run fails, or the agent asks a question | Dead letter at once: the same message id would only return the same failed run | 1 |
| The event is invalid (no `ce_id`, not an alert) | Dead letter at once | 0 |
| The dead-letter topic is down | The event stays in the bus, and the Sensor keeps trying for about 20 minutes. After that it is only in the source topic | – |
| A flood of events | One at a time. The route stops the 5th call in a minute and the 21st in an hour | ≤ 20 an hour |

What to know about the limits:
* The route counts **calls**, including retries and duplicates. It counts per gateway replica, in memory, so a restart
  of the gateway resets it. Calls that it refuses (401, 403, 429) don't count, so nobody else can use the budget up.
* A flood ends in the dead-letter topic, not in a queue: an event waits about 2.5 minutes for the hourly limit.
  To run dead letters later, publish them again with the same `ce_id`. Those that never ran will run.
* kagent remembers a message id as long as the conversation exists (3 days on kind), and refuses it after that. A
  duplicate that comes later is dead-lettered, not run.

## Why not without the waker

A Sensor could call agentgateway itself, with no code. Three things speak against it (Argo Events 1.9.11):
* It sends a fixed `Authorization` header from a Secret, and a Keycloak token expires after minutes.
* It judges a call by its HTTP status. A run that failed comes back as HTTP 200 with the failure in the body.
* Its Kafka trigger, the obvious way to a dead-letter topic, turns TLS verification off and doesn't wait for the broker.

The platform's `agent-waker` (Step 4.4) will replace all of it for many agents: bindings, budgets, a database.

## Run it

```bash
export KUBECONFIG=~/.kube/config-remote
examples/07-ambient-agent/deploy.sh     # topics, clients, ACLs, then the Application
examples/07-ambient-agent/verify.sh     # two agent runs; fits about twice into an hour (the route's limit)
examples/07-ambient-agent/teardown.sh
```

Needs the platform's grants (its Step E.7a) and one `helm upgrade` of its Argo CD bootstrap for the three Argo Events
kinds; `deploy.sh` says so if they are missing.

Expected output of `verify.sh`:

```text
==> Positive checks
  ok   Application ex-07-ambient-agent is Synced/Healthy in project examples
  ok   the pipeline, the waker and the Agent are tracked by ex-07-ambient-agent
==> From the event to the agent
  ok   the platform's route to ex-07-ambient-agent/triage-agent is accepted, with its policy
  ok   EventBus, EventSource and Sensor are ready
  ok   an event on ex07.alerts.v1 wakes the agent, and its run completes
  ok   the agent's reply is about that event
  ok   a duplicate of the event gets the first run's task
  ok   an invalid event goes to ex07.alerts.v1.dlq with the reason
==> Who may start this agent, and what the waker's identity can't do
  ok   no token: 401
  ok   another client of this example: 403
  ok   the waker's token on kagent's API: 403
  ok   the waker's token on another agent's path: 404
  ok   the waker's token directly on kagent's controller: no connection
  ok   another pod of the namespace calls the waker: no connection
  ok   the waker's identity can't publish alerts
  ok   the EventSource's identity can't publish alerts
==> How often it may run
  ok   the route answers 429 above four calls a minute
  ok   an event that meets the limit is retried until it runs, once
==> In kagent
  ok   two events, three records: two agent runs
```

## Files

| Path | What |
|---|---|
| `manifests/events.yaml` | EventBus, Sensor, EventSource |
| `manifests/waker.yaml`, `network-policies.yaml` | the waker, and who may reach what |
| `manifests/agent.yaml`, `runtime.yaml` | the Agent and its kagent runtime (as in 02-mcp-actor-jwt) |
| `prereq/` | topics, ACLs, Keycloak clients, Argo CD's Role |
| `waker/` | the service, and the `publish`, `dead-letters` and `probe` commands that `verify.sh` runs as Jobs |
| `schemas/alert.v1.json` | the event's payload; the attributes are CloudEvents headers |
| `checks.sh` | the checks that need no Argo CD, Substrate or model |
