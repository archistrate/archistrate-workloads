# Repository rulesets

Rulesets are repository settings, so a file here does nothing until it is applied. These JSON files are the
reviewed source of truth. When you change one, re-apply it.

| File | Applies to | Rules |
|---|---|---|
| [main.json](main.json) | the default branch (`main`) | Pushes must go through a PR (0 approvals, squash or rebase only). The `ci-ok` check from [ci.yml](../workflows/ci.yml) must pass. Linear history; no force pushes; no deletion. Repo admins may bypass only when merging a PR, never to push directly. |

`integration_id` `15368` pins `ci-ok` to GitHub Actions. Approvals are 0 because a solo maintainer can't approve their
own PR. This is the same ruleset as the platform's.

## Apply

```bash
gh api -X POST repos/archistrate/archistrate-workloads/rulesets --input .github/rulesets/main.json
# update: find the id, then PUT
gh api repos/archistrate/archistrate-workloads/rulesets --jq '.[] | "\(.id) \(.name)"'
gh api -X PUT repos/archistrate/archistrate-workloads/rulesets/<id> --input .github/rulesets/main.json
```

Apply the ruleset only after `ci.yml` has run once, so GitHub knows the `ci-ok` check.
