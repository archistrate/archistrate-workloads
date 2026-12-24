# Copilot instructions

Follow [AGENTS.md](../AGENTS.md) at the repo root. It is the full guide: layout, rules, examples harness and
validation. The rules you must never break:

* Don't commit, push or merge unless asked. Work on `se3/<step-or-topic>-<slug>` branches. `main` changes only through
  a PR that passes `ci-ok`.
* Never write secrets, keys or kubeconfigs into the repo, and no placeholder passwords: generate them.
* Every unit ships `kind`, `dev` and `prod` overlays; no kind-only values outside overlays; multi-arch images only.
* Examples: namespace `ex-<NN-name>`, the `examples.platform.archistrate.dev/name` label on every object, idempotent
  deploy/teardown, positive and negative checks in `verify.sh`, and a leftover check at the end of teardown.
* Validate with `scripts/lint.sh` and `scripts/render.sh kind dev prod`.
