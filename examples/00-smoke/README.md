# 00-smoke: the examples harness round-trip

**Proves:** an example in this repo reaches the cluster through Argo CD under the restricted `examples` AppProject, and
that project refuses what examples must never do. It is the base for every other example.

**Layer:** Argo CD AppProject `examples` (platform `infrastructure/environments/kind/bootstrap/values.yaml`,
`additionalProjects`). No identity layer is involved.

```mermaid
flowchart LR
  you[deploy.sh<br/>admin kubeconfig] -->|kubectl apply prereq/| ns[Namespace ex-00-smoke<br/>Role/RoleBinding for Argo CD]
  you -->|Application ex-00-smoke<br/>project examples| argo[Argo CD]
  argo -->|git: examples/00-smoke/manifests| repo[(archistrate-workloads)]
  argo -->|sync| cm[ConfigMap smoke]
  argo -.->|refused by the AppProject| neg[other namespaces<br/>ClusterRole<br/>Role]
```

## Run

```bash
examples/00-smoke/deploy.sh
examples/00-smoke/verify.sh
examples/00-smoke/teardown.sh
```

## Expected `verify.sh` output

```text
==> Target: kind context 'kind-archistrate' (KUBECONFIG=/home/you/.kube/config-remote)
==> Positive checks
  ok   Application ex-00-smoke is Synced/Healthy in project examples
  ok   ConfigMap ex-00-smoke/smoke has the message from Git
  ok   ConfigMap is tracked by ex-00-smoke
==> Negative checks (the examples AppProject must refuse these)
    argo cd: application destination server 'https://kubernetes.default.svc' and namespace 'default' do not match any of the allowed destinations in project 'examples'
  ok   destination outside ex-* is refused
    argo cd: one or more synchronization tasks are not valid: resource rbac.authorization.k8s.io:ClusterRole is not permitted in project examples. Retrying attempt #1 at 2:44AM.
  ok   cluster-scoped kind (ClusterRole) is refused
    argo cd: one or more synchronization tasks are not valid: resource rbac.authorization.k8s.io:Role is not permitted in project examples. Retrying attempt #1 at 2:44AM.
  ok   namespaced kind outside the whitelist (Role) is refused
  ok   no forbidden object was created
==> All checks passed.
```

`teardown.sh` ends with `ok   zero leftovers`.
