# 11-kafka-markets: a Kafka streaming lab

**What it proves (K.1):** a deterministic market-data generator, `market-sim`, produces trades, quotes and reference
data into Kafka **as its own least-privilege identity** from an application namespace the platform admits by name
(platform ADR 0010). Each `security_id` always lands on the partition Java's default partitioner picks, and the
brokers refuse every write outside an identity's ACLs and every client without a valid token. Teardown leaves zero
leftovers: topics, ACLs, Keycloak clients, the RustFS bucket and policies included.

It is the first step of the Kafka lab of platform plan Phase K. [DESIGN.md](DESIGN.md) holds the whole design: the
console (K.2–K.3), the lake sink, auditor and lab consumers (K.4), Spark (K.5), the experiments (K.6) and ClickHouse
(K.7).

| Layer | Where |
|---|---|
| Kafka OAUTHBEARER (OIDC client credentials) on the `internal` listener; principal = the token's `azp` | platform `infrastructure/AUTH.md` §4.1, §4.7; workloads [ADR 0003](../../docs/adr/0003-kafka-clients-and-event-contracts.md) |
| ACL-only `KafkaUser`s, literal or prefixed on `ex11.` | [prereq/kafka-users.yaml](prereq/kafka-users.yaml) |
| Data-plane grants for the namespace (listener peer, CA reader, RustFS, Polaris, Spark) | platform ADR 0010 |
| Images: native amd64/arm64, `inputs-<hash>` tags, digest pins | workloads [ADR 0002](../../docs/adr/0002-workload-images.md) |

```mermaid
flowchart LR
  subgraph EX[ex-11-kafka-markets, platform-owned]
    SIM[market-sim-0<br/>StatefulSet]
    LAB[ex11-lab Jobs<br/>deploy / verify / teardown]
    CA[Secret kafka-cluster-ca<br/>ESO copy]
  end
  subgraph K[kafka: internal listener :9096]
    T[(ex11.markets.trades/quotes/instruments.v1)]
    C[(ex11.lab.control.v1 / state.v1 / events.v1)]
  end
  KC[Keycloak realm platform<br/>4 clients, one per component]
  S3[(RustFS bucket ex-11-kafka-markets)]
  SIM -- OAUTHBEARER --> T
  SIM -- spec in, status + checkpoint out --> C
  LAB -- probes as each identity --> K
  SIM & LAB -. client credentials .-> KC
  LAB -. rc pod, root keys .-> S3
```

## The generator

`market-sim` simulates a market with a seed that makes every run reproducible (DESIGN §3.1):
* **Prices:** geometric Brownian motion with a market + 11-sector factor model (Cholesky of the 12×12 factor
  correlation), Merton jumps and a U-shaped intraday volatility. The statistical tests check that one-second
  log-returns are N((μ − σ²/2)Δ, σ²Δ) and that the closed-form correlation matrix is recovered.
* **Events:** Poisson trade and quote arrivals weighted by liquidity tier, bid/ask quotes on each name's tick grid,
  a session calendar (14:30–21:00 UTC simulated, weekends skipped, a 5-minute wall-clock night gap).
* **Determinism:** every draw comes from a ChaCha stream keyed by `(seed, stream)` and positioned by
  `(simulated day, step)`. A restart replays the current day from the day record and its checkpoint, so its `seq`
  counters continue exactly.
* **Knobs** (Git defaults in [config/default.toml](crates/market-sim/config/default.toml), live through the control
  topic): `universe` (★100, applies at the next simulated day), `speed` (★10×), `rate` (★200 events per wall second
  at 10×; **speed is pacing only**, so a simulated day has the same events at any speed, and the wall rate is
  `rate × speed / 10`), `seed`, the delivery mode (`at-most-once`, `at-least-once`, `idempotent` ★,
  `transactional`), `linger_ms` (★500), the partitioner, null keys, skew and late, out-of-order and poison events.
* **Bounded runs:** a control record `market-sim/run/<id>` publishes exactly `count` deterministic trades into an
  `ex11.markets.*` or `ex11.scratch.*` topic, next to the stream (DESIGN §3.1).

Every record is JSON validated by [schemas/](schemas/) (JSON Schema 2020-12, with valid and invalid fixtures),
carries CloudEvents binary-mode headers, and is keyed by `security_id` with `partitioner=murmur2_random`.

### Run it on the workstation

```bash
cargo run -p market-sim -- --max-steps 60                                     # one simulated minute, JSON lines
cargo run -p market-sim --release -- --from 2026-01-05 --to 2026-01-05 --speed max | wc -l   # a whole day
cargo test -p market-sim                                                      # the statistical tests
```

With `--sink kafka` it reads `EX11_KAFKA_BOOTSTRAP`, `EX11_KAFKA_CA`, `EX11_OIDC_TOKEN_ENDPOINT` and
`EX11_OIDC_CLIENT_ID`/`_SECRET` ([ex11-common/src/kafka.rs](crates/ex11-common/src/kafka.rs)). From the workstation
that is the `oauth` listener through kgateway (`kafka-oauth.kind.archistrate.dev:9095`, the Strimzi cluster CA from
`kafka/kafka-cluster-ca-cert`) with the `ex-11-kafka-markets-market-sim` client's secret
(`kubectl -n ex-11-kafka-markets get secret kafka-client-market-sim`). Use `--instance` with another name, so its
checkpoint doesn't collide with the in-cluster `market-sim-0`.

## Run it

Prerequisites: the platform with platform ADR 0010's grants for this namespace (Kafka, Spark, RustFS, Polaris tiers),
`kubectl`, `jq`, `yq`, `git`, and the platform clone next to this one.

```bash
export ARGOCD_WORKLOADS_REPO_TOKEN=...      # while this repo is private
EX11_UNIVERSE=100 EX11_SPEED=10 examples/11-kafka-markets/deploy.sh   # overrides are optional
examples/11-kafka-markets/verify.sh
examples/11-kafka-markets/teardown.sh
```

`deploy.sh` generates the four Kafka identities' secrets (in `keycloak` and here), applies `prereq/` (Argo CD's Role,
the `KafkaTopic`s, `KafkaUser`s and `KeycloakOIDCClient`s), creates the RustFS bucket and per-ServiceAccount policies,
writes the first control record (`EX11_UNIVERSE`, `EX11_SPEED`, `EX11_RATE`, `EX11_SEED`), then lets Argo CD sync
`manifests/`. Re-running it resets `market-sim`'s spec to the Git defaults plus those overrides.

Change the spec live without the console (K.3), as the console's identity:

```bash
source examples/11-kafka-markets/lib.sh
lab console-bff control --spec '{"running": true, "rate": 400, "speed": 20}'
lab console-bff control --key market-sim/run/demo --spec '{"count": 100000, "target": "ex11.scratch.demo", "pace": "max"}'
```

### Expected `verify.sh` output

```text
==> Positive checks
  ok   Application ex-11-kafka-markets is Synced/Healthy in project examples
  ok   StatefulSet, ServiceAccount, ExternalSecret and NetworkPolicy are tracked by ex-11-kafka-markets
  ok   market-sim-0 is ready
  ok   the Strimzi cluster CA was copied into ex-11-kafka-markets by ESO
  ok   10 KafkaTopics are Ready
  ok   4 KafkaUsers are Ready
  ok   RustFS bucket ex-11-kafka-markets and the 3 ServiceAccount policies exist
  ok   the schema fixtures pass and fail as labelled
  ok   offsets advance on every partition of ex11.markets.trades.v1 and ex11.markets.quotes.v1 (as ex-11-kafka-markets-lab)
  ok   each security_id sits on one partition, = murmur2(key) mod 6 (Java's partitioner)
  ok   live trades match trade.v1
  ok   live quotes match quote.v1
  ok   instruments match instrument.v1
  ok   state records match state.v1
  ok   timeline events match lab-event.v1
==> Negative checks (the brokers enforce each identity's ACLs and require a valid token)
  ok   market-sim writing to ex11.markets.bars.1m.v1 is refused (TOPIC_AUTHORIZATION_FAILED)
  ok   market-sim writing to the platform's app-events is refused (TOPIC_AUTHORIZATION_FAILED)
  ok   the read-only auditor writing to ex11.markets.trades.v1 is refused (TOPIC_AUTHORIZATION_FAILED)
  ok   a client without a valid token is refused (SASL authentication failure)
==> All checks passed.
```

Offsets advance only during a simulated session: right after a session ends, the night gap lasts 5 wall minutes, so
the offsets check waits up to 7 minutes.

## Identities

| Component | Keycloak client = KafkaUser | Used in K.1 for |
|---|---|---|
| market-sim | `ex-11-kafka-markets-market-sim` | the stream; a negative check |
| console BFF | `ex-11-kafka-markets-console-bff` | the first control record; teardown's cleanup and proof |
| auditor | `ex-11-kafka-markets-auditor` | a negative check (read-only identity writing) |
| ex11-lab | `ex-11-kafka-markets-lab` | verification reads |

`assign`-only readers (the control and state topics, verification) need `Describe` on a reader group
`ex11.<component>.reader`: librdkafka's `assign()` runs a group handle that looks up the group coordinator. They
never join or commit, so no group is left behind.

## Images

[images.yaml](images.yaml) declares the `services` image (`market-sim`, `ex11-lab`) and its input paths. A branch
push builds it natively for amd64 and arm64 (`.github/workflows/images.yml`) under `inputs-<hash>`; then pin it:

```bash
scripts/images/pin.sh examples/11-kafka-markets    # writes the digest into manifests/kustomization.yaml
```

CI (`images` job) fails until the pin matches the inputs. The image carries the notices of what it links statically
under `/usr/share/doc/ex11-services/`.

## kind ↔ EKS

Examples run on kind only. The EKS analogs: the `internal` listener and Keycloak tokens → the same (or MSK IAM);
the Strimzi CA copy by ESO → the same; the RustFS bucket and policies by `rc` with root keys → an S3 bucket and an
IAM role per ServiceAccount (Pod Identity) from tenant grants (Phase 1); KafkaTopics/KafkaUsers applied by script →
tenant claims (Phase 1).

## Known residue

Transactional ids (`ex11.market-sim.*`) expire on the brokers after `transactional.id.expiration.ms` (7 days); they
can't be listed or deleted without cluster admin rights. The namespace and its Spark `spark` ServiceAccount are
platform-owned and stay.
