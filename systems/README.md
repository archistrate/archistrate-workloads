# systems

Compositions of reusable building blocks into solutions, without copying them:

```
systems/<system>/
  system.yaml                   # which agents, MCP servers, workflows and topics
  bindings.yaml                 # trigger -> agent/workflow
  runbooks/
  deploy/envs/{kind,dev,prod}/
```

Empty until Phase 7 (`agentic-sdlc`).
