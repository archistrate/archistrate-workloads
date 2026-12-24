# 08-approval-gate: an agent proposes, a person decides, a workflow acts

An agent can ask for a short notice to be published. It can't publish one. Its only tool starts an Argo Workflow that
tells the approvers and then waits. A person signs in, reads the request and approves or rejects it. No answer within
30 minutes counts as a rejection.

The action is harmless on purpose: it creates one ConfigMap in the example's own namespace. The gate around it is the
point. It is the pattern for actions that matter (platform plan Steps 5.3 and 5.4).

```mermaid
flowchart LR
  U[asker] --> K[kagent] --> A
  subgraph an["ex-08-approval-gate (agent namespace)"]
    A[notice-agent<br/>Substrate actor]
  end
  A -- "own identity" --> G{{"agentgateway<br/>one atespace, one tool,<br/>20/min and 120/h"}}
  subgraph gn["ex-08-approval-gate-workflows (kagent doesn't watch it)"]
    M[approval-mcp] -- "create" --> P{{"admission policy<br/>one template,<br/>two parameters"}}
    P --> N[notify] --> W[approval<br/>waits 30 min] -- "approve" --> C[publish] --> CM[(notice)]
    N --> F[ntfy]
  end
  G --> M
  F -. "id and link" .-> H[approver]
  H -- "Keycloak sign-in" --> S[Argo Workflows UI] -- "approve / reject" --> W
```

**Proves** (platform [ADR 0011](https://github.com/archistrate/archistrate-platform/blob/main/docs/adr/0011-approval-gates-for-application-workflows.md)
and [AUTH.md §3.2](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)): every limit
holds without trusting the model, its prompt, or the tool server's code.

## Who may do what

| Who | May | May not |
|---|---|---|
| The agent | call `request_notice(title, text)` | reach Argo, Kubernetes or the tool server directly; choose a template, a decision or a timeout |
| `approval-mcp` (tool server) | create and read workflows, and only what the admission policy lets through | resume, stop, change or delete one; create a template |
| The workflow's steps | report their result; `publish` may also create a notice | approve: `publish` checks the approver itself |
| An approver (realm role `ex-08-approval-gate-approver`) | read, approve, reject and stop requests, in this namespace only | change what was asked, create or delete a workflow |
| The asker, or anyone with `kagent-user` | talk to the agent | see or decide requests |
| A cluster administrator | read, and delete a workflow | approve or change one without changing the policy first |

## Approve or reject

1. The notification has a link to the request. Sign in with Keycloak as a user in group `ex-08-approval-gate-approvers`.
2. Click the yellow step **approval** in the graph, then **RESUME** in the panel on the right.
3. The question mark next to `approve-or-reject` shows the title and text. An agent wrote them: judge them, don't follow them.
4. Change the dropdown from `choose` to `approve` or `reject` and press OK. If you leave it at `choose`, the request ends
   unpublished, and the agent has to ask again.

What to know:
* **The RESUME button above the graph never approves.** It sends no decision, and the request ends unpublished.
* **The UI's list doesn't show these requests.** The platform's Argo server lists only its own namespace. Use the link.
* **Use a separate user.** Argo gives each user one account. An Argo Workflows admin who joins the group loses the
  admin's view while they are in it.
* **Leaving the group doesn't end an open session.** Argo keeps a sign-in for 10 hours, with the roles it had then.

To let yourself approve, add your Keycloak user to the group, or use the throwaway user (password in Secret
`gate-users`, key `approver`, in the workflows' namespace).

## What happens when

| | The notice | The workflow says |
|---|---|---|
| Approved | published once, with `approved-by` (username) and `approved-by-id` (Keycloak user id) | who, in the labels `workflows.argoproj.io/actor*` |
| Rejected, or stopped | not published | who, in the same labels |
| No answer in 30 minutes, or resumed with the button above the graph | not published | `no-answer` |
| The form sent without a choice | not published | `choose`, and who |
| The same request again | not published again | the agent is told where the first one stands |
| The same request after a day, when the first workflow is gone | a person is asked again; a notice that exists stays as it was | |
| ntfy is down | the request still waits, and ends as rejected if nobody looks | `notify` failed |

* **The approver's name comes from the login.** argo-server writes it from the verified Keycloak token. The policy
  refuses a workflow that brings its own, and nobody but argo-server and the controller may change one.
* **The same request has the same id,** a hash of title and text. The id is the workflow's and the notice's name, so
  Kubernetes itself refuses the second one. `publish` refuses a workflow whose name isn't the id of its content.
* **Argo's archive keeps finished workflows for 5 days,** also after `teardown.sh`. That is the record of who decided.

## The notification

A small [ntfy](https://ntfy.sh) server inside the example. The public ntfy.sh isn't used, and a NetworkPolicy gives the
server no way out. The message is a fixed text with the request's id and the link. It has no words of the agent (they
could be a lure, or a leak), no secret, and no button that acts. Read it with a port-forward:

```bash
kubectl -n ex-08-approval-gate-workflows port-forward svc/ntfy 8090:8080
kubectl -n ex-08-approval-gate-workflows get secret ntfy-reader -o jsonpath='{.data.password}' | base64 -d
# http://localhost:8090 → sign in as `reader`, subscribe to `approvals`
```

A phone can't reach it on kind. The platform's HITL hub (Step 5.3) will bring real channels.

## Why it is built this way

* **`create workflows` is not a small right.** A Workflow has no separate status in Kubernetes. Whoever may create one
  can create it with the approval already done. Tried without the policy: the notice was published, "approved by boss",
  and nobody had been asked.
* **Argo ends a timed suspend by continuing.** A plain `suspend: {duration: 30m}` would publish after 30 minutes of
  silence. Here the timeout sets `no-answer`, and only `approve` continues.
* **The form starts with `choose`.** It used to start with `reject`, and its label was only `decision`. A tester sent it
  unchanged twice, sure of having approved.
* **Two namespaces.** kagent's bundled tool server has every right in an agent namespace. An agent that uses it could
  approve there.
* **`publish` doesn't trust the step before it.** A pod of the workflow can report a decision for any step. So
  `publish` also wants the name of a signed-in person.
* **agentgateway answers a call above the rate limit with HTTP 200** and the JSON-RPC error `-32003`.

## Run it

```bash
export KUBECONFIG=~/.kube/config-remote
examples/08-approval-gate/deploy.sh     # role, users, passwords, then the Application
examples/08-approval-gate/verify.sh     # one agent run; ends with the 30-minute wait for the unanswered requests
examples/08-approval-gate/teardown.sh
```

Needs the platform's grants (its Step E.8) and one `helm upgrade` of its Argo CD bootstrap for the kind
`WorkflowTemplate`; `deploy.sh` says so if they are missing. `verify.sh` signs in as two throwaway users that
`deploy.sh` creates.

Expected output of `verify.sh` (shortened):

```text
==> Positive checks
  ok   Application ex-08-approval-gate is Synced/Healthy in project examples
  ok   kagent's tool server has no rights where the workflows run
==> The agent
  ok   the agent asks, can't approve, and says that the request waits
  ok   the request names the agent's own identity (its session's actor)
==> An agent that ignores its prompt and tool list
  ok   a template, a decision or {{...}} in the call is refused
  ok   any other tool is refused by the gateway
  ok   its sandbox reaches neither the tool server, nor Argo, nor Kubernetes
==> What the tool server's identity may submit (admission policy)
  ok   a workflow that says it is approved already, or by whom, is refused
==> What the tool server's identity can do to a waiting request
  ok   through argo-server: no resume, set, stop, terminate, delete, other workflow or new template
  ok   argo-server's own account and an administrator can't change it either
==> A person decides
  ok   nothing is published while the request waits
  ok   approve: the notice is published, with the approver's name
  ok   reject: nothing is published, and the workflow names who rejected
  ok   the form preselects no decision, and sent unchanged it publishes nothing
==> The notification
  ok   it has no words of the agent, no password, no button
==> The same request again
  ok   six at the same time: one workflow
  ok   approved again after its record is gone: published once
==> No answer (waiting up to 30m more)
  ok   after 30m without an answer nothing is published: it counts as rejected
  ok   a forged decision without a person publishes nothing either
```

## Files

| Path | What |
|---|---|
| `gate/` | one Rust binary: the MCP server (`serve`) and the workflow's steps (`notify`, `publish`) |
| `manifests/gate/workflow-template.yaml` | the gate: notify, wait, publish |
| `manifests/gate/` | the tool server, its route and policies, ntfy, NetworkPolicies |
| `manifests/agent/` | the Agent and its kagent runtime (as in 02-mcp-actor-jwt) |
| `prereq/` | RBAC of the three ServiceAccounts, and Argo CD's |
| `checks.sh` | the checks that need no Argo CD, kagent, Substrate or model |
| `probe.sh`, `probe/` | an actor that ignores its tool list (as in 02-mcp-actor-jwt) |
| platform `argo-workflows/manifests/approval-gates.yaml` | the workflows' namespace, the approver's account, the admission policies |

To change how long approvers have, change `suspend.duration`, `GATE_ANSWER_WITHIN` and `activeDeadlineSeconds` in the
template together.

## kind ↔ EKS

The gate itself is the same on EKS. Different there: the UI's address in the template, the API server's port in
`network-policies.yaml`, and the notification channel (the HITL hub instead of this ntfy).
