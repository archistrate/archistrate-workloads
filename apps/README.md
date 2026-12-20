# apps

Business apps, web UIs, dashboards and APIs. One folder per app:

```
apps/<app>/
  app.yaml                      # AppManifest: owner, components, claims (db, topics, indices, identity, routes)
  src/ tests/ Dockerfile
  deploy/{chart/ | base/}
  deploy/envs/{kind,dev,prod}/  # all three from the first PR
```

Empty until Phase 2 (golden path).
