# 07-ambient-agent: an agent that an event or a schedule wakes, at most once

An alert lands on a Kafka topic, and an agent triages it. No person is involved: Argo Events reads the topic, a small
Rust service (the `waker`) calls the agent as its own Keycloak client, and agentgateway decides which agent that client
may start and how often. Every run costs LLM tokens, so a duplicate starts no second run, a retry never pays twice, and
what fails for good ends up in a dead-letter topic with the reason.

Once a week, a schedule wakes the same agent in the same way (platform Step E.7b).

**Proves** (platform [AUTH.md §3.4](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)
and [IDENTITIES.md §7.6](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/IDENTITIES.md)):
a machine can start **one** kagent Agent without the role that opens all of them.

```mermaid
flowchart LR
  P[producer] --> T[(ex07.alerts.v1)]
  subgraph ns["namespace ex-07-ambient-agent"]
    ES[EventSource] --> B[(EventBus)] --> S[Sensor]
    C[EventSource<br/>schedule, weekly] --> B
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

## The schedule

`manifests/schedule.yaml` is a calendar EventSource: Mondays at 06:00 UTC. A tick goes through the same Sensor, waker,
identity and route as an event, so it adds no right, and it shares the route's limits.

* **One slot, one run.** Argo gives every tick a random id, so the waker takes the slot instead (the tick's time, rounded
  to the minute). Two ticks of one slot, for example after the clock was set back, are a duplicate like any other.
* **Missed means skipped.** A tick that falls into a time without the EventSource's pod is not caught up.
* **Off:** remove `schedule.yaml` from `kustomization.yaml`. An EventSource can't be paused, and Argo Events runs
  `replicas: 0` as 1.
* **Now:** nobody can fire a calendar by hand. `verify.sh` creates a copy of the schedule, `schedule-now`, that ticks every
  15 seconds and always means the same slot. The Sensor listens to both. It deletes the copy after two ticks.
* **Only the schedule can speak for the schedule.** The waker refuses a record from the topic that uses its `ce_source`.

### Why not kagent's own scheduler

kagent 1.0 has one (`ScheduledRunService`), with a pause and a "run now" that a calendar lacks. It wasn't used here,
because (checked in the source of 1.0.0):
* A schedule is a row in kagent's database, created through its API. It isn't in Git, and Argo CD can't see it.
* The API behind the gateway needs `kagent-user`, the role that starts every agent.
* kagent calls the agent from inside, so the route's limit doesn't apply: the cron expression is the only one.
* It checks its creator's rights when the schedule is created or changed, not when it fires. It goes on after the
  creator has lost the role.
* Deleting a schedule keeps its row and its history for good.

It fits a person who schedules an agent for themselves.

## Duplicates, failures and cost

| What happens | What the pipeline does | Agent runs |
|---|---|---|
| A slot of the schedule ticks twice | The A2A message id is a hash of the schedule's name and the slot, so kagent answers as below | 1 |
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
  To run dead letters later, publish them again with the same `ce_id`. Those that never ran will run. A dead tick can't be
  published again; the next slot is the next chance.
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
examples/07-ambient-agent/verify.sh     # three agent runs, rarely four; fits about twice into an hour (the route's limit)
examples/07-ambient-agent/teardown.sh   # stops the schedule first
```

Needs the platform's grants (its Step E.7a) and one `helm upgrade` of its Argo CD bootstrap for the three Argo Events
kinds; `deploy.sh` says so if they are missing.

Expected output of `verify.sh`:

```text
==> Positive checks
  ok   Application ex-07-ambient-agent is Synced/Healthy in project examples
  ok   the pipeline, the waker and the Agent are tracked by ex-07-ambient-agent
==> From the schedule to the agent
  ok   the schedule is ready, and ticks next on a Monday at 06:00 UTC
  ok   a tick, made now, wakes the agent, and its run completes
  ok   another tick of the same slot gets the first run's task
  ok   in kagent: all ticks together started one agent run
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
  ok   one agent run for each event, also for the one that came twice
```

## Files

| Path | What |
|---|---|
| `manifests/events.yaml` | EventBus, Sensor, EventSource |
| `manifests/schedule.yaml` | the weekly schedule |
| `manifests/waker.yaml`, `network-policies.yaml` | the waker, and who may reach what |
| `manifests/agent.yaml`, `runtime.yaml` | the Agent and its kagent runtime (as in 02-mcp-actor-jwt) |
| `prereq/` | topics, ACLs, Keycloak clients, Argo CD's Role |
| `waker/` | the service, and the `publish`, `dead-letters` and `probe` commands that `verify.sh` runs as Jobs |
| `schemas/alert.v1.json` | the event's payload; the attributes are CloudEvents headers |
| `checks.sh` | the checks that need no Argo CD, Substrate or model |
