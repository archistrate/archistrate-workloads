# agents

kagent agents (every LLM-driven agent runs as a kagent Agent on Agent Substrate). One folder per agent:

```
agents/<agent>/
  charter.yaml                  # governance: owner review required (CODEOWNERS)
  agent.yaml  prompts/  skills/  evals/
  deploy/envs/{kind,dev,prod}/
```

`charter.yaml` is a config document (`config.autonomous.archistrate.dev/v1alpha1`) compiled into Kubernetes objects,
not a CRD. Empty until Phase 2; see `examples/` for script-deployed agents meanwhile.
