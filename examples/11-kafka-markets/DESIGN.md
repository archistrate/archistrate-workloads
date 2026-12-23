# 11-kafka-markets: design

* **Status:** **Approved** by the owner on 2026-12-20 (🔒 platform plan Step K.0), with the decisions in §12. The
  live cluster numbers are in §8. K.1 may start.
* **Date:** 2026-12-20
* **Scope:** the Kafka streaming lab of platform plan Phase K. Namespace `ex-11-kafka-markets`, topic scope `ex11`.
* **Decisions recorded elsewhere:** [ADR 0002](../../docs/adr/0002-workload-images.md) (workload images) and
  [ADR 0003](../../docs/adr/0003-kafka-clients-and-event-contracts.md) (Kafka clients and event contracts). Both
  outlive this example.

This document confirms or changes each design anchor of Phase K, and settles the platform PR list, the kind budget,
D54 (console auth), D55 (lab on/off) and the experiment list. §1 is the summary. The rest is the detail that K.1–K.7
build from.

**What each later step reads** (keeps context packs small): every step reads §1.

| Step | Also reads |
|---|---|
| K.1 | §2, §3, §4.1, §4.3, §8, §9 (P1–P7), §10 |
| K.2a, K.2b | §4.2, §5, §9 (P8) |
| K.3a | §5 (the K.3 rows) |
| K.3b | §5.1, §6 |
| K.4a | §5.1, §6, §7.1, §7.2 |
| K.4b | §5.1, §6, §7.5, §11.1 |
| K.5a | §4.3, §5.1, §7.3 (bars, settings) |
| K.5b | §5.1, §7.3 (spread), §7.4 |
| K.6a, K.6b | §7.5, §8 (shared cluster), §9 (P9), §11 |
| K.7a, K.7b | §3.2, §4.1, §7.6, §9 (P10), §11 (A3) |

## 1. Decisions at a glance

| Area | Plan anchor | K.0 decision | |
|---|---|---|---|
| Price model | GBM, Cholesky-correlated sector shocks, Merton jumps, U-shaped volatility, Poisson arrivals, quotes, session calendar, seed | Same model. Correlation comes from a **market + 11-sector factor model** (Cholesky of the 12×12 factor matrix), not a 500×500 Cholesky. **Simulated clock**: `speed` ★ 10×, configurable 1–60× and live, with a business-day calendar and a night gap | refined |
| Determinism | a seed makes runs deterministic | **Counter-based RNG** keyed by (seed, stream, date, step), so restarts and parallelism don't change the output. A restart fast-forwards the day without producing | refined |
| Instruments | ~500, FIGI-like ids, compacted topic | **Universe size is configurable: ★ 100, range 22–1000**, applied at the next simulated day. The load is set by `rate`, not by the universe size (§8). 3 liquidity tiers (10/30/60% of names) give natural key skew | changed |
| Topics | 7 topics with an `ex11.` prefix | Every topic ends in `.v<major>`. DLQs are **per source topic** (`<topic>.dlq`). New compacted **`ex11.lab.state.v1`** (status) next to `ex11.lab.control.v1` (spec). Console-created topics live under `ex11.scratch.` | changed |
| Keys, partitioning | `security_id`, default murmur2 | Confirmed, but librdkafka's default is `consistent_random` (CRC32). Rust producers **must set `partitioner=murmur2_random`** to match Java/Spark | changed |
| Payload | JSON + JSON Schema; `producer_id`, `seq`, `event_time`, `ingest_time` | Confirmed. The Kafka record timestamp (CreateTime) **is** `ingest_time`; `event_time` is simulated time in the payload. CloudEvents Kafka binding (binary mode) headers on every record | refined |
| Languages | Rust (`rdkafka`), PySpark, React + TS | Confirmed. `rdkafka` 0.40 (librdkafka 2.16), features `cmake-build`, `ssl-vendored`, `curl-static`, `zstd` | confirmed |
| Kafka auth | one Keycloak M2M client + `KafkaUser` per component | Confirmed. Rust: OAUTHBEARER (OIDC client credentials) on the `internal` listener. Spark: OAuth-over-PLAIN (platform precedent). The console's **login** client is separate from its **Kafka** client | refined |
| Console ACLs | only the BFF may create, delete or alter `ex11.*` | Structural rights (Create, Alter, AlterConfigs) only on **`ex11.scratch.`**, so the **broker** enforces "GitOps topics are read-only", not just the UI | changed |
| UI auth (D54) | oauth2-proxy + BFF re-validation; realm roles `kafka-viewers`/`kafka-admins` | D54 confirmed. Following the realm convention, the roles are **`kafka-viewer`/`kafka-admin`**, granted through groups `kafka-viewers`/`kafka-admins` | changed |
| On/off (D55) | compacted control topic + `SparkApplication` create/delete | D55 confirmed, plus the status topic (spec/status, as in Kubernetes) | confirmed |
| Console layout | observe (K.2), manage + lab controls (K.3) | **Two areas** (owner request): **Cluster** for monitoring, with admin actions in context, and **Lab** for every parameter plus start/stop of each producer and consumer (§5.1). K.2 split into K.2a (BFF, auth, cluster/topics/partitions) and K.2b (messages, tail, groups/lag) | changed |
| Spark | watch `ex-11-kafka-markets` or submit via `spark` | **Watch the example namespace** (Spark README "Isolated team namespace", the ADR 0008 pattern). The namespace becomes **platform-owned**. PySpark jobs ship as a ConfigMap (no image) | decided |
| lake-sink | commit after upload; replays overwrite objects | Confirmed, with **deterministic rotation** (offset count or record-timestamp boundary, never wall clock). Without it, the "replay overwrites the same objects" claim is false | changed |
| RustFS | `deploy.sh` applies bucket + user | Web identity: a **policy per ServiceAccount**, no user. Bucket and policies are applied and deleted by a new `_lib/rustfs.sh`, because the platform's `grants.txt` is additive-only. The network allow-list and web-identity opt-in are a platform PR | changed |
| Metrics | JMX metrics, Kafka Exporter, PodMonitors | ★ `strimziMetricsReporter` (no JMX agent; upstream dashboards exist) + Kafka Exporter + PodMonitors as their own element | decided |
| Cruise Control | optional, for the operations experiments | Included, **off by default**, switched on and off at runtime with a platform script (P9) | decided |
| Broker disk | 1 Gi volumes; retention.bytes, zstd | Confirmed as a **convention**: the PVs are host bind mounts (the log directories see 899 GB free), so 1 Gi isn't enforced. Lab worst case ≈ 570 MiB/broker (§8). Measured: small batches cost up to 7× more disk per event, so the generator lingers ★ 500 ms to fill them | refined |
| Experiments | 7 themes, ch. 3–14 | 35 experiments (§11), mapped to the 2nd-edition chapters (owner-confirmed) and to the owner's six themes. **Break it on purpose** (owner request): each run makes a prediction, injects a fault and collects its own evidence for the explanation. Levers: N-event publishes into scratch topics, 8 individually controlled **lab consumers**, an **event timeline** topic, broker stop/start helpers (§11.1) | refined |
| Kafka → ClickHouse (K.7) | Kafka engine ★, compared with `KafkaConnect` | **Three paths, including our own consumer application:** the ClickHouse Kafka engine (★), Strimzi `KafkaConnect` + the ClickHouse sink, and **`ch-sink`**, a Rust consumer on the same framework as lake-sink (§7.6). Fits the plan as is: D53 already named the custom consumer | refined |

## 2. Topology

```mermaid
flowchart LR
  subgraph EX[ex-11-kafka-markets, platform-owned namespace]
    GEN[market-sim]
    OP[oauth2-proxy]
    CON[kafka-console<br/>Rust BFF + React SPA]
    SINK[lake-sink<br/>StatefulSet]
    LCON[lab-consumer ×8<br/>StatefulSet, stopped by default]
    CHS[ch-sink, K.7]
    AUD[market-auditor]
    SPK[SparkApplications<br/>created by the BFF]
    LAB[ex11-lab Jobs<br/>probes, cleanup, experiments]
  end
  subgraph KAFKA[ns kafka: 3 nodes, KRaft, Kafka 4.3]
    INT[internal listener :9096<br/>TLS, OAUTHBEARER + PLAIN]
    T[(ex11.markets.*<br/>ex11.lab.*)]
  end
  KC[Keycloak<br/>iam.kind.archistrate.dev]
  S3[(RustFS bucket<br/>ex-11-kafka-markets)]
  ICE[(Polaris catalog lakehouse<br/>namespace ex11_markets)]
  GW[kgateway<br/>kafka-lab.kind.archistrate.dev]
  GEN & CON & SINK & AUD & LAB & LCON & CHS -- OAUTHBEARER --> INT
  SPK -- OAuth over PLAIN --> INT
  INT --- T
  GEN & CON & SINK & AUD & LAB & LCON & CHS -. client credentials .-> KC
  SINK -- Parquet --> S3
  SPK -- checkpoints, raw reads --> S3
  SPK -- Iceberg --> ICE
  CON -- read-only --> S3
  CON -- create/delete --> SPK
  CHS -- inserts --> CH[(ClickHouse, Phase C)]
  GW --> OP --> CON
  OP -. OIDC code flow .-> KC
```

* **Network path.** In-cluster clients use the `internal` listener (`kafka-kafka-bootstrap.kafka.svc:9096`). Its
  Strimzi-generated NetworkPolicy gains the example namespace (platform PR P2). The workstation uses the `oauth`
  listener through kgateway (SNI `kafka-oauth*.kind.archistrate.dev:9095`), as `oauth-smoke-test.sh` does.
* **TLS trust.** Brokers present Strimzi cluster-CA certificates. An ExternalSecret copies `kafka-cluster-ca-cert`
  (`ca.crt` for librdkafka, `ca.p12` + password for Spark) into the namespace through a SecretStore and the
  `external-secrets-kafka-ca` ServiceAccount (the Spark tier's pattern). The token endpoint
  `https://iam.kind.archistrate.dev` resolves in-cluster through the CoreDNS rewrite. Its certificate is trusted
  through the `kind-gateway-ca` ConfigMap, which trust-manager puts in every namespace except `argocd`
  (librdkafka `https.ca.location`; `SSL_CERT_DIR` for the BFF's HTTP client).
* **Why OAUTHBEARER needs that URL.** Both OAuth listeners pin `iss=https://iam.kind.archistrate.dev/realms/platform`.
  Tokens fetched from the in-cluster `keycloak-service:8080` carry `http://…:8080` and would be rejected. PLAIN
  avoids this because the broker fetches the token itself and skips the issuer check (AUTH.md §4.1, §4.7).

## 3. Event model

### 3.1 Simulator (`market-sim`)

**Universe and load knobs** (all configurable; Git defaults, overridden at deploy time or live through the control
topic, §6):

| Knob | ★ Default | Range | When it applies | What it changes |
|---|---|---|---|---|
| `universe` | 100 instruments | 22–1000 (at least 2 per sector) | at the next simulated day, or on restart | names, the instruments topic, Spark state, bars per minute |
| `speed` | 10× | 1–60×, or `max` in backfill | live, at the next step | wall pacing only. The events of a simulated day are the same at any speed, apart from `ingest_time` |
| `rate` | 200 events/s (about 50 trades, 150 quotes) | 1–2,000 | live | Kafka, sink and Spark load. **This is the load knob.** It is the wall rate **at the reference speed 10×**: the model generates `rate / 10` events per simulated second, so the wall rate is `rate × speed / 10` (owner decision in K.1; the alternative, a fixed wall rate, would make the events depend on `speed`) |

* **Prefix-stable universe.** Instrument *k* (id, ticker, sector, tier, parameters) is a function of `(seed, k)`,
  and its tier is drawn per instrument (10/30/60% of names in tiers 1/2/3). Growing from 100 to 200 keeps the first
  100 unchanged and adds 100; shrinking delists the tail with tombstones on the instruments topic.
* `deploy.sh` takes `EX11_UNIVERSE`, `EX11_SPEED`, `EX11_RATE` and `EX11_SEED`, and writes them as the first control
  record, so a smaller or faster lab needs no Git change.

**Bounded runs** (for experiments; owner request, 2026-12-20). Besides the continuous stream, the generator accepts
**runs**: "publish exactly `count` events into `target`".
* **Spec.** A control record under key `market-sim/run/<run-id>`, with `count` (e.g. 100,000), `target` (an
  `ex11.markets.*` or `ex11.scratch.*` topic), `seed`, `universe`, `pace` (`max` or a rate), `key_mode`
  (`security_id` ★ or `none`: null keys, sticky partitioning) and the delivery settings.
* **Same events every time.** A run is deterministic: the same spec gives the same N events. It runs next to the
  continuous stream without touching it.
* **Progress and restarts.** The run reports progress (`published / count`) and its end to `ex11.lab.state.v1` and
  `ex11.lab.events.v1`. If the generator restarts mid-run, the run resumes from its checkpoint.
* **Where it's started.** From the Lab area ("Publish N events") or from an experiment script.
* **Size.** 100,000 events into a 6-partition scratch topic take ~4–6 MB on disk at full batching, well inside the
  scratch cap (§3.2).

**Clock and calendar.**
* Simulated business days start at `start_date` (★ 2026-01-05) and skip weekends.
* A session is 6.5 simulated hours (14:30–21:00 UTC). It runs at `speed` simulated seconds per wall second (★ 10,
  so one day ≈ 39 wall minutes). A night gap follows (★ 5 wall minutes) with no trades or quotes. That exercises idle
  partitions and watermarks.
* `event_time` is simulated time (RFC 3339, UTC, microseconds). `ingest_time` is the wall clock at `produce()`, and
  the record timestamp is set to it explicitly. So `offsetsForTimes`, retention and the console's "by timestamp"
  browse work in wall time, while Spark windows on `event_time`. "Event time is not the record timestamp" is one of
  the lessons.
* Backfill mode (`--from <date> --to <date> --speed max`) produces whole days as fast as possible, for replay
  experiments and statistical tests.

**Price process** (per instrument *i*, step Δ = 1 simulated second):
* `S(t+Δ) = S(t)·exp((μᵢ − λκ − σᵢ(τ)²/2)Δ + σᵢ(τ)√Δ·Zᵢ + Jᵢ)`.
* **Correlation (factor model).** `F ~ N(0, C_F)` over 12 factors (market + 11 GICS-style sectors), drawn as `L·u`
  with `L = chol(C_F)`. Then `Zᵢ = bᵢ·F + sᵢ·εᵢ`, with `sᵢ = √(1 − bᵢᵀC_F bᵢ)` so `Var(Zᵢ) = 1`. The implied
  correlation is `bᵢᵀC_F bⱼ`: high within a sector, lower across sectors. This costs O(12) per instrument per step,
  instead of an N×N Cholesky over the whole universe, and the test has a closed-form target.
* **Jumps (Merton).** `Jᵢ = Σ Y`, with `N ~ Poisson(λΔ)` jumps of size `Y ~ N(μ_J, σ_J²)`. The drift is compensated
  by `κ = e^{μ_J + σ_J²/2} − 1`.
* **Intraday volatility.** `σᵢ(τ) = σᵢ·g(τ)`, with `τ` ∈ [0,1] the fraction of the session elapsed and
  `g(τ) = c·(1 + a·e^{−τ/b} + a·e^{−(1−τ)/b})` (★ a = 1.5, b = 0.08). `c` normalises `∫g² = 1`, so the daily
  variance is unchanged.
* **Parameters.** ★ `μᵢ ~ N(6%, 4%)` a year. `σᵢ` by tier: 20/35/55% a year. Market factor 15%, sector factors 10%
  a year. ★ `λ` = 0.3 jumps a day per name, `μ_J = −1%`, `σ_J = 4%`. All live in a versioned
  `crates/market-sim/config/default.toml` (built into the binary; `--config` replaces it).

**Trades and quotes.**
* **Arrivals.** Trades are Poisson with intensity `R·wᵢ·h(τ)`:
  * `R` = the trade share of the wall-clock `rate` (★ 200 events/s in total, about 50 trades and 150 quotes);
  * `wᵢ` = the tier weight: tiers 1/2/3 carry 60/30/10% of trades;
  * `h` = the U-shaped intraday profile.
* **Quotes.** Mid = `S`. The half-spread is `max(tick/2, mid·sₜᵢₑᵣ·(1 + k·|r|/σ√Δ))`, so it widens with volatility.
  Quotes update as their own Poisson process and after every trade.
* **Trade prices and sizes.** Trades fill at the bid or ask; the side is 50/50 plus a small momentum term. Sizes are
  lognormal by tier, rounded to lots. Prices are on the instrument's tick grid (4 decimals).
* **Experiment knobs** (all off by default):
  * `skew.mode` (`none`, `hot-key` with `hot_share` ★ 0.3, or `sector`);
  * `late_pct` and `late_max` (shift `event_time` back);
  * `ooo_pct` (swap emission order inside a small window);
  * `poison_pct` (malformed or schema-invalid records, for the DLQ);
  * `partitioner` (`murmur2_random` ★ or `sector`) and `key_mode` (`security_id` ★ or `none`: null keys, so the
    producer's sticky partitioner spreads one security over every partition, which is the ordering experiment G7).

**Determinism.**
* Every random draw comes from a ChaCha stream seeded with a hash of `(seed, stream, sim_date, step)`, where the
  stream is `market`, `sector/<k>` or `instr/<id>`. The output doesn't depend on thread scheduling, or on whether a
  day ran in one process or two.
* **What a seed fixes.** A given seed, universe size and date always produce the same events, byte-identical except
  `ingest_time`. The state topic records a hash of the effective configuration, so the auditor and the replay
  experiments can tell when two runs are comparable.
* **Restart.** The simulator replays the day from its start without producing (seconds of CPU) to rebuild per-key
  `seq` counters. Then it continues from the checkpoint.

**Delivery modes and checkpoints.** A checkpoint is `{sim_date, step}` in `ex11.lab.state.v1` under key
`market-sim/<instance>`.

| `delivery` | Producer settings | Checkpoint written | After a crash |
|---|---|---|---|
| `at-most-once` | `acks=0` | before sending a step | gaps |
| `at-least-once` | `acks=all`, idempotence off | after the step's delivery reports | duplicates (and reordering on retries) |
| `idempotent` ★ | `acks=all`, `enable.idempotence=true` (explicit: librdkafka defaults to false) | after delivery reports | duplicates only for the last step (none from retries) |
| `transactional` | `transactional.id=ex11.market-sim.<instance>` | **inside the step's transaction** | none for `read_committed` readers |

The auditor (§7) counts the outcome of each mode, which is experiment D1/D4.

**Batching.** In every mode the generator uses zstd and ★ `linger.ms=500`, plus `batch.size` large enough not to
cut batches early. At the default rate a partition receives only ~8 trades and ~25 quotes a second, so a short
linger sends one-record batches, which barely compress. Measured on representative records with their CloudEvents
headers:

| Records per batch | 1 | 2 | 4 | 8 | 16 | 64 |
|---|---|---|---|---|---|---|
| On-disk bytes per record, with headers | ~414 | ~231 | ~138 | ~86 | ~61 | ~41 |
| On-disk bytes per record, without headers | ~281 | ~160 | ~97 | ~65 | ~48 | ~33 |

500 ms is 5 simulated seconds at 10×, invisible in 1-minute bars. It does add up to half a second to the measured
end-to-end latency, and experiment B6 makes that trade-off visible.

### 3.2 Topics

All topics are `KafkaTopic` CRs applied by `deploy.sh` into `kafka` (pre-tenancy compromise), labelled with the
example label. All have RF 3, `min.insync.replicas` 2 and `compression.type=zstd` (producers send zstd, so the
broker never recompresses; other codecs are recompressed, which protects the disk).

| Topic | Part. | Cleanup | `retention.bytes` / partition | `segment.bytes` | Key | Producers → consumers |
|---|---|---|---|---|---|---|
| `ex11.markets.instruments.v1` | 1 | compact | — | 1 MiB, `segment.ms` 10 min | `security_id` | market-sim → all |
| `ex11.markets.trades.v1` | 6 | delete | 24 MiB (`retention.ms` 7 d) | 8 MiB | `security_id` | market-sim → lake-sink, Spark, auditor, console, ClickHouse (K.7) |
| `ex11.markets.quotes.v1` | 6 | delete | 24 MiB | 8 MiB | `security_id` | market-sim → Spark, auditor, console |
| `ex11.markets.bars.1m.v1` | 3 | delete | 8 MiB | 4 MiB | `security_id` | Spark → auditor, console |
| `ex11.markets.trades.v1.dlq` | 1 | delete | 8 MiB | 4 MiB | original key | lake-sink, Spark → console |
| `ex11.markets.quotes.v1.dlq` | 1 | delete | 8 MiB | 4 MiB | original key | Spark → console |
| `ex11.connect.configs`, `.offsets`, `.status` (K.7b) | 1 each | compact | — | 1 MiB, `segment.ms` 10 min | Connect's | Kafka Connect ↔ itself |
| `ex11.connect.dlq` (K.7b) | 1 | delete | 8 MiB | 4 MiB | original key | the ClickHouse sink connector → console |
| `ex11.lab.control.v1` | 1 | compact | — | 1 MiB, `segment.ms` 10 min | component | console → components |
| `ex11.lab.state.v1` | 1 | compact | — | 1 MiB, `segment.ms` 10 min | `<component>/<instance>` | components → console |
| `ex11.lab.audit.v1` | 1 | delete | 16 MiB (`retention.ms` 30 d) | 4 MiB | target resource | console → console |
| `ex11.lab.events.v1` | 1 | delete | 16 MiB (`retention.ms` 7 d) | 4 MiB | `<component>/<instance>` | every component → console, experiment scripts. The **timeline**: starts, stops, crashes, rebalances (revoked/assigned partitions, generation, protocol), commits, processed offset ranges, producer errors, run progress |
| `ex11.scratch.*` | ≤ 12 | either | ★ 8 MiB, ≤ 32 MiB (BFF-enforced; all scratch topics ★ ≤ 64 MiB, raisable to 256 MiB in the BFF's config) | 4 MiB | any | console, generator runs, lab consumers, experiments |

* Six partitions put two leaders on each broker, and leave room for "more consumers than partitions".
* Compacted topics set `min.cleanable.dirty.ratio=0.1` and a short `segment.ms`, so compaction is visible within
  minutes. The active segment is never compacted, which is a lesson of its own.
* No producer has `Create` on `ex11.markets.`/`ex11.lab.`, so a typo can't auto-create a topic.

### 3.3 Payloads, schemas and headers

* **Schemas.** JSON Schema 2020-12, one file per record type in `schemas/` (D16): `trade.v1.json`, `quote.v1.json`,
  `instrument.v1.json`, `bar-1m.v1.json`, `control.v1.json`, `state.v1.json`, `audit.v1.json`, and (added in K.1) the
  timeline's `lab-event.v1.json`. Each has valid and
  invalid fixtures. CI validates the fixtures, and the Rust types round-trip them.
* **Common fields.**
  * `producer_id` (stable instance name, e.g. `market-sim-0`);
  * `seq` (per producer, key, topic and `sim_date`, from 1);
  * `sim_date`, `event_time`, `ingest_time`.
  * `event_id` = `<producer_id>:<entity>:<security_id>:<sim_date>:<seq>` is deterministic and is the dedup key. The
    entity (`trade`, `quote`, `instrument`) is part of it because `seq` counts per topic, and CloudEvents needs
    `ce_source` + `ce_id` to be unique (changed in K.1).
* **Prices.** JSON numbers with at most 4 decimals (`multipleOf: 0.0001`). Consumers read them as `DECIMAL(18,4)`,
  so OHLC reconciles exactly. VWAP is a double, compared with a relative tolerance of 1e-9.
* **Per type.**
  * `trade`: `security_id`, `ticker`, `price`, `size`, `side` (`B`/`S`), `venue`;
  * `quote`: `bid_px`, `bid_sz`, `ask_px`, `ask_sz`;
  * `instrument`: `ticker`, `name`, `sector`, `tier`, `tick_size`, `lot_size`, `currency`, `active`. A tombstone
    delists the instrument;
  * `bar-1m`: `window_start`, `window_end`, `open`, `high`, `low`, `close`, `volume`, `vwap`, `trade_count`.
* **Headers** (CloudEvents Kafka binding, binary mode; rehearsal for platform step 4.1):
  * `ce_specversion=1.0`;
  * `ce_id` = `event_id`;
  * `ce_source=/ex-11-kafka-markets/market-sim/<producer_id>`;
  * `ce_type=dev.archistrate.ex11.markets.trade.v1`;
  * `ce_time` = `event_time`;
  * `ce_dataschema` (repository path);
  * `content-type=application/json`.

  The payload stays self-contained on purpose. Spark and ClickHouse read the value without parsing headers; routers
  and tracing read the headers without parsing the value.
* **Evolution.** Within a major version only optional fields may be added, and consumers ignore unknown fields. A
  breaking change gets a new topic (`.v2`) and a dual-write period. Spelled out in ADR 0003.

### 3.4 Dead-letter queues

* A consumer that can't parse or validate a record writes the **original key and value bytes** to `<topic>.dlq`,
  with headers `ex11.dlq.reason`, `ex11.dlq.error`, `ex11.dlq.source` (`topic/partition/offset`),
  `ex11.dlq.consumer` and `ex11.dlq.time`. Then it commits past the record and increments a counter.
* A poison record never blocks a partition.
* Exception (K.7b): the ClickHouse sink connector writes to `ex11.connect.dlq`, with Connect's own headers
  (`__connect.errors.*`). It gives up on whole batches, not on single records, so valid trades can be in there.
* The console lists DLQ records and decodes the headers. Re-driving them is out of scope (§13).

## 4. Identities and access

### 4.1 Kafka principals

One Keycloak confidential client per component. `clientId` = `KafkaUser` name = Kafka principal (`azp`). The clients
are `KeycloakOIDCClient`s in `prereq/`. `deploy.sh` generates their secrets and writes them twice: once into the
`keycloak` namespace (the CR's `secretRef`) and once into the example namespace (the consumer). Nothing is
committed. Every ACL is literal or prefixed on `ex11.`; none uses `*`. Every component also has Write, Describe on
`ex11.lab.events.v1` (the timeline), not repeated in the table.

| Component (ServiceAccount) | Client / `KafkaUser` | Mechanism | Topic ACLs | Group / txn ACLs |
|---|---|---|---|---|
| market-sim (`market-sim`) | `ex-11-kafka-markets-market-sim` | OAUTHBEARER | Write, Describe: trades, quotes, instruments, prefix `ex11.scratch.` (bounded runs). Read, Write, Describe: `ex11.lab.state.v1`. Read, Describe: `ex11.lab.control.v1` | TransactionalId prefix `ex11.market-sim`: Write, Describe. Group prefix `ex11.market-sim`: Describe only (see below) |
| kafka-console BFF (`kafka-console`) | `ex-11-kafka-markets-console-bff` | OAUTHBEARER | Read, Describe, DescribeConfigs, Delete: prefix `ex11.`. Create, Alter, AlterConfigs, Write: prefix `ex11.scratch.`. Write: `ex11.lab.control.v1`, `ex11.lab.audit.v1` (and the events topic, for Spark lifecycle events) | Group prefix `ex11.`: Read, Describe, Delete. Cluster: Describe, DescribeConfigs |
| lake-sink (`lake-sink`) | `ex-11-kafka-markets-lake-sink` | OAUTHBEARER | Read, Describe: trades, quotes. Write, Describe: both DLQs. Read: control. Write: state | Group prefix `ex11.lake-sink`: Read (the group and its control reader `ex11.lake-sink.reader`; K.4a) |
| market-auditor (`market-auditor`) | `ex-11-kafka-markets-auditor` | OAUTHBEARER | Read, Describe: trades, quotes, bars, instruments (the day's start, K.4a), prefix `ex11.scratch.` (to audit a run). Read: control. Write: state | Group prefix `ex11.auditor`: Read |
| Spark jobs (`spark`, from the Spark chart) | `ex-11-kafka-markets-spark` | OAuth-over-PLAIN | Read, Describe: trades, quotes, instruments, prefix `ex11.scratch.`. Write, Describe: bars. No DLQ write (K.5a: a poison trade parses to nulls and is dropped; lake-sink's DLQ keeps its bytes) | Group prefix `ex11.spark` (the source's `groupIdPrefix`): Read, Describe |
| lab-consumer ×8 (`lab-consumer`) | `ex-11-kafka-markets-lab-consumer` | OAUTHBEARER | Read, Describe: prefix `ex11.markets.`, prefix `ex11.scratch.`. Write, Describe: prefix `ex11.scratch.` (consume-transform-produce output). Read: control. Read, Write: state (an instance reads its own status at start for a crash's marker; K.4b) | Group prefix `ex11.lab-consumer`: Read, Describe. TransactionalId prefix `ex11.lab-consumer`: Write, Describe |
| ch-sink (`ch-sink`, K.7a) | `ex-11-kafka-markets-ch-sink` | OAUTHBEARER | Read, Describe: trades. Read: control. Write: state. No DLQ write: lake-sink already puts the topic's poison records there | Group prefix `ex11.ch-sink`: Read |
| Kafka Connect (`ex11-connect`, Strimzi's; K.7b) | `ex-11-kafka-markets-connect` | OAuth-over-PLAIN | Read, Describe: trades. Read, Write, Describe, DescribeConfigs: prefix `ex11.connect.` (its three topics and the DLQ) | Group prefix `ex11.connect` (the worker's group and `ex11.connect.<connector>`): Read, Describe |
| ClickHouse servers (the platform's) | `clickhouse` | OAUTHBEARER | Read, Describe: trades (platform grant, K.7a) | Group `clickhouse.ex11_markets`; the console BFF also has Read, Describe and Delete on it |
| ex11-lab Jobs (`ex11-lab`) | `ex-11-kafka-markets-lab` | OAUTHBEARER | Read, Describe: prefix `ex11.`. Create, Write, Delete, Alter, AlterConfigs: prefix `ex11.scratch.` | Group prefix `ex11.lab`: Read, Delete. TransactionalId prefix `ex11.lab`: Write, Describe |

* **Reader groups (found in K.1).** librdkafka's `assign()` needs a consumer-group handle, which looks up the group
  coordinator, so an `assign`-only reader (control, state, verification) needs `Describe` on its `group.id`, even
  though it never joins or commits. Readers use `ex11.<component>.reader`; only market-sim needed a new ACL for it.
* **Why `Delete` on all of `ex11.`.** `DeleteRecords` needs the same `Delete` ACL as `DeleteTopics`, so the broker
  can't allow one without the other. The BFF refuses to delete a topic that has a `KafkaTopic` CR. If it were
  bypassed, the Strimzi Topic Operator would recreate the topic. This residual risk is accepted and documented.
* **Not granted.** The BFF never gets cluster-level `Alter`: no `ElectLeaders`, no partition reassignment, no
  `AlterClientQuotas`. Those are experiment-script actions that use admin credentials and `KafkaTopic`/`KafkaUser`
  CR edits (the GitOps-shaped way).
* **Quotas.** Client quotas for the backpressure experiments are set in the example's own `KafkaUser.spec.quotas`.
  No platform change is needed.
* **Expected verify.sh denials** (an `ex11-lab probe` Job running as the named identity):
  * market-sim writing to `ex11.markets.bars.1m.v1` → `TOPIC_AUTHORIZATION_FAILED`;
  * market-sim writing to the platform's `app-events` → `TOPIC_AUTHORIZATION_FAILED`;
  * the read-only auditor writing to trades → `TOPIC_AUTHORIZATION_FAILED`;
  * no token → SASL authentication failure.

### 4.2 Console users (D54)

* **Edge.** oauth2-proxy (platform-mirrored image) runs in the namespace behind `kafka-lab.kind.archistrate.dev`.
  Client `ex-11-kafka-markets-console`: STANDARD flow, PKCE, scope `openid profile email microprofile-jwt`.
  `allowed_groups` = `kafka-viewer`, `kafka-admin` (realm roles in the `groups` claim). `cookie_refresh` 4m.
  `pass_access_token`, so the BFF receives the access token.
* **BFF.** It accepts traffic only from oauth2-proxy (NetworkPolicy), and re-validates the JWT: signature (JWKS),
  `iss`, `exp`, `azp=ex-11-kafka-markets-console`. Reads need `kafka-viewer` or `kafka-admin`; every mutation needs
  `kafka-admin`. Each mutation needs a typed confirmation and writes an `audit.v1` record: `sub`, username, roles,
  action, target, parameters, before/after, result. No token reaches the browser.
* **Realm (platform PR P5).** Roles `kafka-viewer` and `kafka-admin`; groups `kafka-viewers` and `kafka-admins`; both
  roles in the `microprofile-jwt` scope mapping. `platform-admin` joins `kafka-admins`. The roles are product-wide;
  K.7 and later Kafka UIs reuse them.
* **Throwaway users** (`_lib/keycloak.sh`):
  * `ex-11-kafka-markets-viewer` (`kafka-viewers`);
  * `ex-11-kafka-markets-admin` (`kafka-admins`);
  * `ex-11-kafka-markets-nobody` (no Kafka group).

  `verify.sh` signs them in with the scripted authorization-code flow that the platform's
  `scripts/kagent/lib-kagent-user.sh` uses, generalised into `_lib/oidc.sh` (K.2). No password grant.

### 4.3 Kubernetes, S3 and Polaris

| Grant | Where | How |
|---|---|---|
| Argo CD's Role in the namespace | `prereq/argocd-rbac.yaml` | as in `01-hello-agent` |
| BFF: `sparkapplications` create/get/list/watch/delete; pods get/list | Role in `ex-11-kafka-markets` (`prereq/`) | admin-applied; the `examples` project never syncs RBAC |
| BFF: `kafkatopics`, `kafkausers`, `kafkas`, `kafkanodepools` get/list/watch (GitOps-managed topics, the ACLs, the cluster's version and node pools) | Role `ex-11-kafka-markets-console-read` in `kafka` (`prereq/console-rbac.yaml`) | admin-applied cross-namespace read (pre-tenancy compromise) |
| BFF: PromQL on Prometheus `:9090` (replica sizes, partition rates, the KRaft quorum; K.2b: lag history) | platform `monitoring` NetworkPolicy `prometheus-from-app-namespaces`, the `kafka-console` pod only (platform ADR 0010, monitoring row; P8) | Prometheus has no authorization, so the grant names one pod, not the namespace |
| S3 `ex-11-kafka-markets`: lake-sink rw `raw/`; spark rw `checkpoints/` and `reports/` (K.5b), ro `raw/`; kafka-console ro `*` | RustFS policies named `system:serviceaccount:ex-11-kafka-markets:<sa>` | `_lib/rustfs.sh` (K.1, root keys through an `rc` pod, like platforms/rustfs "Operations"). The opt-in and the network allow-list are platform PR P3 |
| Iceberg namespace `ex11_markets` in catalog `lakehouse`, and nothing else (owner decision, 2026-12-20) | Polaris principal `service-account-ex-11-kafka-markets-spark`; principal role `ex-11-kafka-markets-writer`; catalog role on `lakehouse` with table and namespace privileges on `ex11_markets` only. Keycloak realm role `polaris-ex-11-kafka-markets-writer` (Polaris maps `polaris-*` to principal roles) on the client's service account, added to its tokens by a **client-level** scope mapping and emitted in `groups` by a client-level mapper (not the shared `microprofile-jwt` scope, which Keycloak applies only to holders of its own roles) | `_lib/polaris.sh` (K.5, management API as root, pre-tenancy compromise). `ex_extra_leftovers` also checks `polaris-ex-11-kafka-markets-*` realm roles, outside `_lib/keycloak.sh`'s `ex-<NN-name>-*` naming. The network path is platform PR P7 |
| BFF: read-only Iceberg snapshot view (Cluster area, K.5a) | Polaris principal `service-account-ex-11-kafka-markets-console-bff` with a reader role on `ex11_markets` only (realm role `polaris-ex-11-kafka-markets-reader`, same mechanism) | `_lib/polaris.sh` (K.5) |

## 5. Console scope (K.2 observe, K.3 manage and Lab)

The console has **two separate areas**: monitoring stays apart from running the lab (owner request, 2026-12-20).

| Area | What it holds | Who |
|---|---|---|
| **Cluster** (monitoring) | Everything in the table below: cluster, topics, partitions, messages, live tail, groups, lake, metrics. Kafka admin actions (scratch topics, delete records, offset resets) are buttons in context, shown only to `kafka-admin` | viewers read, admins act |
| **Lab** (§5.1) | Every simulation and pipeline parameter, and start/stop for every producer and consumer | viewers see it read-only, admins change it |

Feature checklist for the Cluster area against Kafbat UI, AKHQ and Redpanda Console. None of them is deployed.

| Feature | Kafbat / AKHQ / Redpanda | Lab console | Step |
|---|---|---|---|
| Cluster: KRaft quorum (leader, voters, lag), brokers, versions, broker configs | ✓ / ✓ / ✓ | ✓ (metadata, `DescribeConfigs`; the quorum from the raft metrics, the version from the `Kafka` CR). The **active controller** is the quorum leader: under KRaft, metadata's controller id is a random live broker that forwards admin requests | K.2a |
| Topics: list, partitions, RF, ISR, size, retention, cleanup policy | ✓ / ✓ / ✓ | ✓, plus a **GitOps-managed** badge and the owning `KafkaTopic` | K.2a |
| Partition drill-down: leader, replicas, ISR, log start/end, size, rate, under-replicated | ✓ / ✓ / ✓ | ✓ (metadata, watermarks; replica sizes and records/s from `kafka_log_log_size`/`_logendoffset`) | K.2a |
| Messages: by partition + offset, by timestamp, by key | ✓ / ✓ / ✓ | ✓. "By key" hashes with murmur2 to the partition and scans a bounded window: Kafka has no key index, and the UI says so | K.2b |
| Content filter | ✓ (CEL/JS) / ✓ / ✓ (JS) | substring or JSON-pointer equality over a bounded scan (★ 10k records) | K.2b |
| Live tail | ✓ / ✓ / ✓ | ✓ SSE; `assign` without a group, so no offsets move. A bounded buffer (★ 1,000) drops and counts. ★ 3 tails per user | K.2b |
| Consumer groups: members, assignment, lag per partition and over time, protocol (classic/consumer) | ✓ / ✓ / ✓ | ✓ (`DescribeConsumerGroups`, `ListConsumerGroupOffsets`; history from Kafka Exporter) | K.2b |
| **Event timeline** (rebalances with revoked/assigned partitions, joins, leaves, crashes, commits, run progress) and **live lag** sampled every 2 s from the Admin API, so a one-minute experiment has a curve (Prometheus keeps the long history at its scrape interval) | partial / – / partial | ✓ from `ex11.lab.events.v1`, with markers for Lab actions | K.4 |
| Schema view | registry / registry / registry | the topic's JSON Schema from Git, compiled into the BFF: the same text the components validate with (no ConfigMap). Each record is checked against the schema its `ce_dataschema` header names | K.2b |
| ACLs (read-only) | ✓ / ✓ / ✓ | `ex11.` ACLs from the `KafkaUser` CRs | K.2b |
| Quotas (read-only) | ✓ / – / ✓ | the `KafkaUser` quotas | K.3 |
| Create/delete topic, alter config, add partitions | ✓ / ✓ / ✓ | `ex11.scratch.*` only. Adding partitions warns that the key → partition mapping changes | K.3 |
| Delete records before an offset | ✓ / ✓ / ✓ | ✓ on every `ex11.*` topic | K.3 |
| Reset group offsets (earliest, latest, timestamp, offset) | ✓ / ✓ / ✓ | ✓, only for an empty group (otherwise refused with the member list) | K.3 |
| Produce a message | ✓ / ✓ / ✓ | scratch topics only | K.3 |
| Lab controls: parameters, start/stop of producers and consumers | – | the **Lab** area (§5.1) | K.3, grows in K.4/K.5 |
| Lake: objects, Parquet preview; Iceberg snapshots | – | ✓ objects + Parquet preview (K.4); Iceberg snapshots through a read-only Polaris principal for the BFF on `ex11_markets` (K.5) | K.4/K.5 |
| Kafka Connect, ksqlDB, data masking, multi-cluster | ✓ / ✓ / ✓ | out of scope | — |

**Where the Cluster area's data comes from (K.2a, found in the build).** rust-rdkafka 0.40 wraps metadata,
`DescribeConfigs` and watermarks, but not `DescribeCluster`, `DescribeConsumerGroups` or `ListOffsets` (librdkafka has
them; K.2b calls the group ones through `rdkafka-sys` if the classic `ListGroups`/`DescribeGroups` path can't show
consumer-protocol groups). librdkafka has **no** `DescribeMetadataQuorum` or `DescribeLogDirs` at all, so the quorum,
replica sizes and partition rates come from Prometheus (P8). Two things the lab can teach from this:
* the broker's topic metrics replace `.` with `_` (and keep `-`), so the series of `ex11.markets.trades.v1` carry
  `topic="ex11_markets_trades_v1"`. This is why Kafka warns that topic names differing only in `.` and `_` collide
  in metrics;
* the controller id in a metadata response changes between calls: under KRaft it names a random broker.

**Messages, tails and groups (K.2b, found in the build).**
* The group calls (ListConsumerGroups, DescribeConsumerGroups, ListConsumerGroupOffsets) go through `rdkafka-sys`
  in `ex11-common::groups`: the classic path can't describe **consumer-protocol** (KIP-848) groups, and
  `ex11-lab list`/`cleanup` need to see them too. Consumer groups report the `uniform` assignor and a target
  assignment; classic ones the client's `range`.
* Kafka Exporter's series keep the real topic name (`topic="ex11.markets.trades.v1"`), unlike the reporter's.
* Envoy's default route timeout (15 s) would cut a live tail, so tails have their own path, `/api/tail/{topic}`,
  with a 960 s timeout on the HTTPRoute; the BFF ends a tail after 15 minutes. oauth2-proxy's upstream timeout only
  bounds the response headers.
* Browsing defaults to `read_committed` (the lab has transactional producers); `isolation=uncommitted` shows open
  and aborted transactions' records.

**Admin actions (K.3a, found in the build).**
* Kafka's AlterConfigs (the API rust-rdkafka wraps; IncrementalAlterConfigs isn't) **replaces** every dynamic
  config of the resource. Sending only the changed key would silently drop the topic's other overrides
  (`segment.bytes`, `retention.bytes`, `compression.type`), so the BFF sends the current overrides with the change
  merged in, and `verify.sh` checks that they survive.
* librdkafka's `allow.auto.create.topics` defaults to **true for producers** (false for consumers). The BFF's
  producer, after writing to a scratch topic, refreshed that topic's metadata and the broker (with
  `auto.create.topics.enable` at its default, true) **recreated the topic 4 min 16 s after the console deleted
  it**, with 1 partition and no overrides, so `retention.bytes=-1`, outside the scratch budget. The BFF's identity
  holds `Create` on `ex11.scratch.`. Every ex11 producer now sets it to false (workloads ADR 0003, decision 6).
* A reset is refused by the BFF (409, naming the members) while the group has members. The coordinator would refuse
  an outside commit to a live generation anyway, and a member would overwrite the offsets at its next commit.
* The audit topic is append-only for the console (DeleteRecords on it is refused by the BFF; the broker's
  `Delete` ACL on `ex11.` would allow it).

### 5.1 Lab area

A separate page (its own route and navigation entry). It is a form over the control topic (§6): it shows each
component's **spec** (what was asked) next to its **status** (what is applied), the way `kubectl` shows spec and
status.

| Panel | Controls | Applies | Step |
|---|---|---|---|
| **Status strip** | Each component: running/paused, events/s, lag, `observed_generation` vs `generation` (a "pending" badge until they match), last heartbeat | — | K.3 |
| **Producer: market-sim** | Start / stop production. `universe` (22–1000), `speed` (1–60×), `rate` (1–2,000/s), `seed`, `delivery` (`at-most-once` / `at-least-once` / `idempotent` / `transactional`), `acks`, `linger_ms`, `partitioner`, `skew` (+ `hot_share`), `late_pct`/`late_max`, `ooo_pct`, `poison_pct` | live, except `universe` and `seed` (next simulated day) and `delivery` (restarts the producer session; the form says so) | K.3 |
| **Consumer: lake-sink** | Start / pause consumption. `max_records`, `rotate`, `upload_delay_ms` (B4), upload queue size, `group_protocol` (classic / consumer), assignor | pause/resume live; batch settings at the next batch; protocol and assignor rebuild the consumer in-process (a rebalance; the form says so) | K.4 |
| **Consumer: market-auditor** | Start / pause. Reset its view to the start of the simulated day | live | K.4 |
| **Lab consumers** (8 instances, §7.5) | Per instance: **start**, **stop** (graceful: leaves the group), **pause** (stays in the group), **crash** (exits without leaving), **slow** (processing delay). Shared settings with per-instance overrides: `topic`, `group`, `processing_delay_ms`, `commit` (`auto` / `before` / `after` / `transactional`), `group_protocol`, assignor, static membership on/off, `session_timeout_ms`, `max_poll_interval_ms`, `crash_after` (records) | live; protocol, assignor, membership and timeouts rebuild the consumer (a rebalance; the form says so) | K.4 |
| **Publish N events** (a generator run, §3.1) | `count`, `target` topic (pick or create a scratch topic: name, partitions), `seed`, `pace`, `key_mode`, delivery settings; progress bar | one run per request | K.4 |
| **Timeline** | The event timeline of every component, filterable by group and instance, with Lab actions marked | — | K.4 |
| **Brokers (read-only)** | Leaders per broker, ISR, under-replicated partitions, quorum. Stopping a broker stays an experiment-script action (§11.1) | — | K.4 |
| **Spark: bars stream** | Start / stop (creates or deletes the `SparkApplication`). `max_offsets_per_trigger`, trigger interval, watermark delay. Status: query progress, rows dropped by the watermark, state size | on the next start (the form offers "restart now") | K.5a |
| **Spark: reconcile** | Run for a simulated date, then show the result (counts, mismatches, dropped-row explanation) | one run per request | K.5b |
| **Presets** | Apply a named set of values: `default`, `small-fast` (universe 22, speed 60), `burst` (rate × 10). K.6a adds one for each experiment that is a setting of one component (`g1-hot-key`, `b7-evicted`, `g3-eager`, …) and `calm`, which takes them all back | as above, per field | K.3/K.6 |
| **Reset** | Per component: tombstone the control record, back to the Git defaults | as above | K.3 |
| **Platform (read-only)** | Cruise Control on/off, with the command that switches it (P9); Kafka Exporter and metrics status | — | K.3 |

* **Rules for every change.**
  * The form validates against `control.v1.json` (the same schema the components enforce).
  * An admin action bumps `generation` and writes an `audit.v1` record.
  * Changes that disrupt data need a typed confirmation: `delivery`, `universe`, `partitioner`, stopping a Spark
    stream. Rate and speed changes don't.
* **Cruise Control stays read-only here.** Switching it means patching an Argo CD Application in `argocd` and rolling
  the shared brokers. Doing that from the example's BFF would need cluster-wide write rights that no example
  holds, so it stays an admin command (`scripts/kafka/cruise-control.sh`).
* **Each component adds its own panel in the step that builds it** (K.4, K.5). K.3 builds the page, the producer
  panel and the framework: the schema-driven form, spec/status, audit and presets.

**The Lab area (K.3b, found in the build).**
* **A reset had no generation, and `market-sim` ignored it while running.** A tombstone has no value to carry
  `generation`, and `market-sim` only applied a tombstone at start. Now the writer (the BFF, `ex11-lab control
  --delete`) puts the generation in an `ex11_generation` header, and `market-sim` treats a tombstone as an empty spec
  (every field the Git default) at that generation, live. It also no longer skips a record whose generation equals
  the one it holds: a header-less tombstone after `deploy.sh`'s generation 0 would have been ignored.
* **Generations keep increasing after compaction.** A tombstone is dropped `delete.retention.ms` (1 day) after its
  segment is cleaned, and with it the key's last generation. The BFF writes the next generation above both the
  key's record and every `observed_generation` the component's instances report.
* **The schema accepted specs `market-sim` rejects.** `acks` 0 or 1 turns idempotence off, but the default delivery
  mode is idempotent, so `{"acks": "1"}` validated and then left the generator on its old spec with an error.
  `control.v1.json` now requires a non-idempotent `delivery` next to `acks` 0/1, and the BFF also resolves every
  change with `market-sim`'s own `Knobs::apply` (the crate is a library), so the form, the BFF and the component
  agree.
* **`effective` showed the requested universe.** `market-sim` reported its requested knobs as `effective`, so a
  universe change looked applied while the market still ran the old names until the next day. `effective` now has
  the running day's `universe` and `seed`; the requested ones stay in `pending` until the day turns.
* **Typed confirmation**, beyond the list above: `seed` (restarts the market at `start_date`) and `key_mode` (null
  keys spread a security over every partition, like a `partitioner` change). A preset or reset needs it when it
  changes one of them.
* **API.** `GET /api/lab` (spec, the spec resolved against the Git defaults, every instance's status with its
  heartbeat age, presets, and the platform's read-only switches), `PATCH /api/lab/{component}` (a merge patch: `null`
  removes an override), `POST /api/lab/{component}/presets/{name}`, `DELETE /api/lab/{component}` (the tombstone).
  Audit actions `lab-update`, `lab-preset`, `lab-reset` on target `lab/<component>`. The BFF answers 503 to a change
  until it has read the control topic to its end, so a generation is never computed from a partial view.

**The Spark bars stream (K.5a, found in the build).**
* **Start and stop are actions, not a spec field.** The other components apply `running` themselves; Spark has no
  process to apply it until the BFF creates one. So `POST /api/lab/spark-bars/start` creates the `SparkApplication`
  `ex11-bars-stream` from the resolved `spark-bars` spec, `…/stop` deletes it, and `…/restart` ("restart now") deletes
  it, waits until the API server no longer has it, and creates it again. Stop and restart need the typed
  confirmation. The application carries the spec's generation in annotation `ex11.lab/generation`; the panel shows
  "pending: next start" while the spec's generation differs. Audit actions `lab-spark-start`, `lab-spark-stop`,
  `lab-spark-restart` on `lab/spark-bars`; each is also a `lab-action` on the timeline.
* **The spec** (`control.v1.json` `spark_bars_spec`): `max_offsets_per_trigger`, `trigger_s`, `watermark_s`
  (simulated seconds), `starting_offsets` (only used without a checkpoint) and `checkpoint`, the directory name under
  `checkpoints/<query>/`. R2 needs a restart *without* the checkpoint, and deleting objects in S3 from the console
  would need a write grant it shouldn't have: a new name gives a fresh checkpoint, and the old one stays until
  teardown. A new name is disruptive (typed confirmation).
* **Progress comes from the driver.** Spark's metrics source has the rates and the state size but not
  `numRowsDroppedByWatermark`, which S1 needs. The job registers a `StreamingQueryListener` and serves, on port 8090
  of the driver, each query's last progress, totals since the driver started (input rows, rows dropped by the
  watermark, the largest batch) and recent batches (`GET /progress`), and a check of the Iceberg table on the running
  application (`GET /table`: rows, distinct (security, minute) keys, minutes without a bar per simulated date, recent
  snapshots). The BFF finds the driver pod by label and reads both by pod IP (NetworkPolicy `spark-driver-progress`).
  The totals restart at 0 with a new driver; K.5b's reconciliation has to account for that.
* **API.** `GET /api/lab` adds a `spark` block to the `spark-bars` component (the application, its operator state and
  attempt, the driver pod, `in_sync`, the spec it was started with, the progress). `GET /api/lab/spark-bars/table`
  proxies the table check; `GET /api/lake/iceberg` reads the tables' metadata from Polaris (§4.3).

**Spark: reconcile (K.5b, found in the build).**
* **A run is a request, not a spec.** The console creates the `SparkApplication` itself, so there is nobody to read a
  control record: `spark-reconcile` has none (a change from §6's list). `POST /api/lab/spark-reconcile`
  `{"sim_date", "checkpoint"?}` creates `ex11-reconcile-<UTC time>` with the parameters as arguments and annotations;
  the checkpoint defaults to the `spark-bars` spec's. The BFF refuses a date the lake doesn't have and a checkpoint the
  stream never ran with. `DELETE /api/lab/spark-reconcile/{run_id}` cancels a run. Audit actions
  `lab-spark-reconcile`, `lab-spark-reconcile-cancel` on `lab/spark-reconcile`; a run is also a `lab-action` on the
  timeline.
* **The result is an object.** `reconcile.py` writes `reports/reconcile/<run_id>.json`, which outlives the application
  (`ttlAfterStopMillis`, 1 h) and the BFF. `GET /api/lab/spark-reconcile` returns the last 20 reports, the runs the
  operator knows, the lake's dates and the checkpoints that have a ledger (§7.4).
* **`spark.max_concurrent` (§6) is enforced here first:** K.5a had one application. `CONSOLE_SPARK_MAX_CONCURRENT` (★ 1)
  counts every `SparkApplication` with the example's label whose pods the operator hasn't released, and a start beyond
  it is a 409 that names what runs. So the stream has to stop before a reconcile run, and its driver's counters are
  gone by then: that is why the stream keeps a ledger.
* **API of the bars stream:** the spec adds `spread` and `quote_lookback_s`; `GET /api/lab/spark-bars/spreads` proxies
  the driver's check of `trade_spreads`.

**Lab consumers, runs, timeline and brokers (K.4b, found in the build).**
* **Instance keys share one generation sequence.** The lab consumers' shared spec is key `lab-consumer`, an
  instance's overrides key `lab-consumer/<n>`; an instance applies the shared spec with its overrides on top, at the
  maximum of the two keys' generations. The BFF (and `ex11-lab control`) writes the next generation above every key
  of the component and every `observed_generation`, so any change moves that maximum: a crash at one generation is
  never confused with the next change.
* **Runs** are written by the BFF as `market-sim/run/<id>` (kind `run`, `market_sim_run`), only into a topic that
  exists (the panel creates a scratch topic first, with the normal admin action and its budget); an id that hasn't
  ended is refused (409), a cancel is a tombstone. Audit actions `lab-run`, `lab-run-cancel`.
* **The timeline is the evidence.** The BFF keeps the last 20,000 events of `ex11.lab.events.v1` (from
  `OffsetTail`), and every Lab action also lands there as a `lab-action` event (component `kafka-console`, instance
  = the user), plus `marker`s an experiment posts for steps that aren't Lab actions (`POST /api/lab/markers`). The
  analysis of a group (duplicates, gaps, owners, moves) is `ex11-common::evidence`, served by
  `GET /api/lab/evidence?group=` and used by both the Timeline panel and the experiment scripts, so the panel and the
  results file can't disagree; `ex11-lab evidence` runs the same code in a Job. It reports `complete: false` when the
  console's buffer no longer reaches back to the group's join.
* **API.** `PATCH`/`DELETE /api/lab/{component}/instances/{n}` (n < 8), `POST /api/lab/runs`,
  `DELETE /api/lab/runs/{id}`, `GET /api/lab/timeline?group=&instance=&component=&kind=&since=&limit=`,
  `GET /api/lab/evidence?group=&topic=`, `GET /api/lab/brokers` (the Cluster view's brokers and quorum, plus per
  broker the example's leaders, replicas and ISR memberships, and any under-replicated or offline `ex11` partition),
  `POST /api/lab/markers`. `GET /api/lab` adds `runs` and, per lab-consumer instance, its `ordinal`, overrides,
  resolved `desired` spec and expected generation.

## 6. Control plane (D55)

* `ex11.lab.control.v1` (compacted) holds the **spec**: key = component (`market-sim`, `lake-sink`, `ch-sink`,
  `auditor`, `spark-bars`), value = `control.v1`: `generation`, `running`, `updated_by`, plus the
  component's own fields (the §5.1 panels list them all; for `market-sim`: `universe`, `speed`, `rate`, `seed`,
  `delivery`, `acks`, `linger_ms`, `skew`, `late_pct`, `ooo_pct`, `poison_pct`, `partitioner`). `control.v1.json`
  is one schema with a sub-schema per component, shared by the Lab form, the BFF and the components. A tombstone
  means "use the Git defaults"; its generation rides in the `ex11_generation` header (K.3b). `universe` takes effect at the next simulated day; the state record shows both the
  requested and the effective value.
* `ex11.lab.state.v1` (compacted) holds the **status**: key = `<component>/<instance>`, value = `state.v1`
  (`observed_generation`, `phase`, the applied settings, rates, the last checkpoint, a heartbeat). The console shows
  spec next to status, as Kubernetes does.
* **Startup.** A component reads both topics from the beginning with `assign` (no group) to the end, so compaction
  gives it the latest value per key. Then it applies the spec and keeps tailing. Defaults come from a Git ConfigMap.
  K.1 has no console yet, so `deploy.sh` writes the `EX11_*` overrides (§3.1) as the console identity, which is the
  only control-topic writer. K.3 adds the console writer.
* **Consumers.** `running: false` → `pause()` on every assigned partition, while still calling `poll()`, so the
  group stays alive (`max.poll.interval.ms`).
* **Instances and one-shot actions.** Keys can name one instance (`lab-consumer/3`) or a run
  (`market-sim/run/<id>`). An action that must happen once (`crash`, `rebalance now`, a run) carries the `generation`
  it belongs to. The instance records the generation before acting, so a restart never repeats it. For a lab
  consumer's crash (K.4b) the record is a file on the pod's emptyDir, published to `ex11.lab.state.v1` by the next
  worker (§7.5): a write to Kafka first would leave a window for the crash. **Pause is not stop:** a paused consumer keeps its partitions (no rebalance, its lag grows), while a stopped
  one leaves the group and its partitions move. The Lab form spells out the difference, because it's the point of G6.
* **Spark.** The BFF reconciles: `running: true` → create the `SparkApplication` from a template in its ConfigMap,
  labelled with the example label; `false` → delete it. The BFF re-reads the topic on restart, so state survives
  pod restarts. It runs at most `spark.max_concurrent` applications at once (★ 1, configurable; §8 explains the
  memory) and refuses a start beyond that, naming the running one. As built, starts are actions (K.5a) and a
  reconcile run is a request without a control record (K.5b, §5.1).
* **Why not alternatives.** Replica scaling would fight Argo CD `selfHeal`, and ConfigMap edits would need write
  RBAC plus `ignoreDifferences`. Neither teaches anything about Kafka. D55 stands.

## 7. Processing

### 7.1 lake-sink (Rust, K.4)

* **Layout.** Trades (★; quotes are opt-in) land as Parquet (zstd) at
  `s3://ex-11-kafka-markets/raw/<topic>/date=<sim_date>/hour=<HH>/<partition>-<firstOffset>-<lastOffset>.parquet`.
  A batch that spans hours writes one object per hour, and every one of them carries the batch's offset range.
* **Deterministic rotation.** A batch closes at the first record whose offset reaches `start + max_records`
  (★ 50,000), or whose **record timestamp** crosses a `rotate` boundary (★ 5 min). It never closes on wall-clock
  time.
  * Why: after a crash, the replay rebuilds the same batches, so the same object names are overwritten.
  * A wall-clock flush would produce overlapping objects (`p0-100-199` and `p0-100-249`), which is duplication.
  * The `--rotate-wall-clock` flag exists only as the negative control of experiment D5.
* **Commits.** `enable.auto.offset.store=false`. An offset is stored (and committed) only after its object is
  uploaded. That's at-least-once delivery with idempotent overwrites, so the result is effectively exactly-once.
* **Group membership.** Cooperative-sticky assignment (★ classic protocol; KIP-848 `consumer` is an experiment).
  Static membership: `group.instance.id` = the StatefulSet pod name. On revoke it drops unfinished batches and
  commits what was uploaded.
* **Backpressure.** A bounded upload queue (★ 4 batches). When it's full, the sink `pause()`s its partitions and
  `resume()`s when the queue drains.
* **Libraries.** `aws-sdk-s3` (default credential chain = web identity; `AWS_ENDPOINT_URL_S3` and path-style come
  from the manifest), plus `arrow`/`parquet`.

**lake-sink (K.4a, found in the build).**
* **`rd_kafka_offset_store()` stores offset + 1.** It takes the last *processed* offset. The first version passed the
  offset after the batch, so every restart skipped one record per partition. A local `kill -9` test found it: the
  coverage showed a one-offset gap at the restart point while the auditor stayed clean, because the record was in
  Kafka. The sink now stores the batch's last covered offset.
* **A batch covers up to the closing record − 1**, not to its last record. Offsets without a record (transaction
  markers) then sit inside a batch, and the coverage of a healthy partition is contiguous.
* **A static member blocks `DeleteGroups`.** After the pod goes, the group stays non-empty until
  `session.timeout.ms` (45 s) expires the member. `ex11-lab cleanup` (teardown) retries `NON_EMPTY_GROUP` for up to
  90 s.
* **The Rust SDK ignores `AWS_CA_BUNDLE`.** The platform injects it with the other web-identity settings, so
  `ex11-common::s3` builds the HTTPS client with that file trusted next to the system roots. The SDK's TLS
  (rustls + AWS-LC) brought one new license, ISC, into `deny.toml` (owner-approved).
* **An open batch waits for the next record.** At night (5 wall minutes between simulated days) or with production
  stopped, the open batches stay open and uncommitted: their records show as lag. That is the price of deterministic
  rotation; `verify.sh` waits for a simulated day before it measures.
* **A new `rotate_s` waits for the open batch** to close at the old boundary (up to 5 minutes): the experiments wait
  for that before they measure (K.6a).
* **Changing `max_records` or `rotate_s` needs a typed confirmation.** A replay across the change cuts other batches
  than the uploaded ones, so the lake can get overlapping objects (the D5 lesson, in the Lab).
* **The console checks the lake against the group.** `/api/lake/coverage` lists the objects of a topic, computes each
  partition's batches, gaps and overlaps, and compares them with `ex11.lake-sink`'s committed offsets: an offset
  committed but in no object would be loss.
* **Every Kafka client of a process rewrote one CA file.** `ex11-common` writes the token endpoint's CA bundle (system
  roots + the kind gateway CA) to `/tmp/ex11-https-ca-<pid>.pem` for each client it configures, while librdkafka
  threads of the earlier clients may read it. lake-sink makes five clients at start and logged `error adding trust
  anchors` and one failed token fetch (likely K.3b's one-off `Local: Authentication failure` too). The file is now
  written beside and renamed into place.
* **Argo CD needs a Role for the PodMonitor.** The examples AppProject whitelists `PodMonitor` (P4), but the
  controller's rights in the namespace come from the example's Role (`prereq/argocd-rbac.yaml`), which now lists
  `monitoring.coreos.com/podmonitors`.

### 7.2 market-auditor (Rust, K.4)

* A `read_committed` consumer of trades, quotes and bars. It checks `seq` per `(producer_id, key, topic, sim_date)`
  for gaps, duplicates and reordering, and checks bar invariants (`low ≤ open, close ≤ high`; volume > 0).
* **Stateless by design.** On start it rebuilds its view by seeking to the start of the current simulated day
  (`offsetsForTimes`). The retained log is its state store.
* **Metrics.** Prometheus: `ex11_audit_gaps_total`, `ex11_audit_duplicates_total`, `ex11_audit_reordered_total`,
  `ex11_e2e_latency_seconds` (consume wall time − record timestamp), labelled by topic. A `/report` JSON endpoint
  serves `verify.sh` and the experiments.

**market-auditor (K.4a, found in the build).**
* **Where the simulated day starts.** The auditor reads the compacted instruments topic: its latest `sim_date` is the
  current day, and the earliest record time among that day's instruments is the day's wall-clock start (market-sim
  publishes the instruments first). `offsetsForTimes` at that time gives each partition's start. The auditor therefore
  also reads instruments (an ACL added to §4.1).
* **Retention can delete the day's start.** At a high `rate`, 24 MiB per partition holds less than a day. Where the
  view starts at the log start (and it isn't 0), the first seq of each key is a *baseline*, not a gap; a day that
  begins during the view is judged everywhere.
* **Missing, not gaps.** A jump records its seqs as holes. A hole that arrives later is *reordered* (out-of-order
  delivery, not loss); `missing` counts the holes still open. `clean` = nothing missing, no duplicates, no broken
  bars.
* **Latency counts only live records**, from the high watermark at the view's start on: the catch-up after a start or
  a view reset would otherwise fill the histogram with minutes.
* **A view that starts before the first simulated day** (an empty instruments topic) starts at the log start, with
  no `sim_date`, and judges every partition from its first record.
* **A view reset is a spec field.** The Lab's button writes the time into `reset_view`; a new value rebuilds the view.
  It is idempotent, so a restart applying it again is harmless.
* **Its catch-up was OOMKilled at 128 Mi.** Replaying a busy simulated day (verify's `burst` preset, then a view
  reset) on 15 partitions held ~87 MB with `queued.max.messages.kbytes` 4096 and crossed the limit on the cluster,
  then crash-looped, because every start replays the day again. librdkafka bounds its prefetch by payload bytes and
  message count, not by the buffers behind them, so the auditor now also caps `queued.min.messages` (2,000) and
  fetches small (`max.partition.fetch.bytes` 128 KiB, `fetch.max.bytes` 1 MiB, the floor `message.max.bytes`
  allows): the same 740k-record replay peaks at 42 MB, at about 8k records/s. lake-sink got the same treatment.

### 7.3 Spark Structured Streaming (PySpark, K.5a; the spread join in K.5b)

* **Runtime.** Platform image `spark:4.0.4-1`. The jobs (`bars_stream.py`, `bars_batch.py`, `reconcile.py`) come
  from a ConfigMap mounted at `/opt/ex11/jobs`; `mainApplicationFile: local:///opt/ex11/jobs/…`. They build on the
  platform's `kafka_to_lakehouse.py`. ★ 1 driver + 1 executor, `1g` each, which is ≈ 1.4 GiB per pod with PySpark's
  0.4 memory-overhead factor, so ≈ 2.8 GiB per application. Both queries (bars and bars-to-Kafka) run in the same
  application.
* **Bars.**
  * Kafka trades → `from_json` (DECIMAL prices) → `withWatermark("event_time", "2 minutes")` (simulated time; 12
    wall seconds at 10×).
  * 1-minute OHLCV + VWAP + count, in append mode.
  * Written to Iceberg `lakehouse.ex11_markets.bars_1m`, partitioned by the identity column `sim_date` (Spark README:
    transform partitions fail on the streaming write path).
  * Exactly-once: Iceberg's streaming writer records the query id and epoch in the snapshot summary and skips an
    epoch it already committed.
* **Bars back to Kafka.** A second query reads the Iceberg table incrementally and writes
  `ex11.markets.bars.1m.v1` (at-least-once). Iceberg is the source of truth, and both queries keep their own
  checkpoints.
* **Spread (trade ⋈ quote).** The effective spread needs the latest quote at or before each trade. ★ An as-of join
  with `transformWithStateInPandas` (Spark 4.0): the last quote per `security_id` is state, with TTL. If the
  platform image lacks pandas/pyarrow, the fallback is an interval join (`quote.event_time` ∈ [trade − 5 s, trade])
  followed by `max_by`.
* **Settings.** RocksDB state store with changelog checkpointing. Checkpoints at
  `s3a://ex-11-kafka-markets/checkpoints/<query>/`. `groupIdPrefix=ex11.spark`, `maxOffsetsPerTrigger` ★ 20,000,
  trigger ★ 10 s.
* **Spark has no lag in Kafka.** Spark's Kafka source keeps its offsets in the checkpoint and never commits them, so
  Kafka Exporter shows no lag for `ex11.spark*`. The console takes Spark progress from the driver metrics instead.
  That's a lesson too.

**As built (K.5a).**
* **Deduplication.** The bars query drops duplicate `event_id`s within the watermark
  (`dropDuplicatesWithinWatermark`) before it aggregates, so an at-least-once producer's retries don't count twice,
  as K.5b's batch de-duplicates. Two stateful operators in append mode share the watermark; late rows are dropped by
  the first one, and the progress sums `numRowsDroppedByWatermark` over both.
* **Open and close** are `min_by`/`max_by` of the price by `(event_time, seq)`: `first()` has no defined order in a
  streaming aggregation. VWAP is summed in DECIMAL and divided once, then cast to a double.
* **Settings fixed in the application:** `spark.sql.shuffle.partitions` 6 (the number of state stores, fixed in the
  checkpoint; Spark's default 200 would make 200 RocksDB instances per operator), session time zone UTC, RocksDB with
  changelog checkpointing, `kafka.isolation.level` `read_committed` (market-sim's transactional mode),
  `failOnDataLoss` false (retention and the Lab's DeleteRecords move the log start), the Kafka CA as a PEM
  truststore (`kafka.ssl.truststore.type=PEM`, the same `ca.crt` the Rust components read; no PKCS12 copy).
* **What the platform's defaults don't fit here.** The example's identity can't write the History Server's
  `lakehouse/spark-events/`, so the event log is off. Iceberg data files use the credentials Polaris vends for the
  table's location (`lakehouse/warehouse/ex11_markets/…`); S3A (the checkpoints) uses the `spark` ServiceAccount's
  web identity, whose RustFS policy has `checkpoints/` only.
* **The bars topic** gets the CloudEvents binary-mode headers (§3.3) from the Kafka sink's `headers` column; `ce_id`
  is `spark-bars:bar:<security_id>:<window_start>`, so a replayed bar has the same id.
* **The table** has `write.metadata.delete-after-commit.enabled` (50 metadata versions). Snapshots aren't expired:
  a commit every 10 s adds about 8,600 snapshots a day, which the lab's teardown removes. Expiry is a K.6 lever if a
  long run needs it.
* **The platform image has no pandas or pyarrow** (checked in the K.5a build), so K.5b takes the interval-join
  fallback above, not `transformWithStateInPandas`.
* **A local test** (`spark/test_bars_stream.py`) runs the pipeline in the platform image without Kafka or Polaris:
  text files in, a Hadoop Iceberg catalog out. It covers OHLCV and VWAP, the de-duplication, a watermark drop, the
  bar-1m.v1 records and their headers, a restart with the checkpoint (no duplicates) and one without it (duplicates).

**Found in the verify (K.5a).**
* **The operator never watched the namespace.** It reads `watchedNamespaces` only at start (dynamic config is off),
  and the chart doesn't roll it when its ConfigMap changes; K.1 added `ex-11-kafka-markets` a day after its last
  start, so the first `SparkApplication` got no status at all. The platform's operator pod now carries the list as
  an annotation, so a new namespace rolls it.
* **Polaris saw no principal role.** It maps `polaris-*` entries of the token's `groups` claim, which only the
  `microprofile-jwt` scope emits, and Keycloak applies a client scope with role scope mappings only to a subject
  holding one of those roles: requesting the scope was silently ignored. `_lib/polaris.sh` gives each client its own
  `groups` mapper (realm roles, filtered by the client's scope mappings).
* **Vended credentials failed for reads.** For a read-only vend Polaris adds `kms:Decrypt` on
  `arn:aws:kms:<region>:<account>:key/*` to the session policy, and RustFS STS rejects the policy. The platform's
  kind catalog now sets `kmsUnavailable` (RustFS has no KMS), as Polaris's own RustFS test does.
* **The first spec change didn't show as pending.** A stream started from the Git defaults was stamped generation 0,
  the same as the first control record; it now has no generation until a record exists.
* Argo CD's Role in the namespace needed `configmaps` (the jobs ConfigMap).

**The spread, as built (K.5b).**
* **Not the interval join.** The fallback above works, but it reads its state once per (trade, quote) pair, and at the
  open a liquid name has hundreds of quotes in the lookback. Measured on one core from the start of a day, 20,000
  trades and 60,000 quotes per batch, lookback 120 s: **38 s, then 78 s** a batch even with the in-memory state store.
  With RocksDB, next to the bars query, the first batch took 139 s and held the only task slot: the bars waited.
* **An as-of join over sliding windows** instead: trades and quotes are united, each with its own watermark (the
  query's is the lower one, so neither topic makes the other late), and grouped per security into windows of one
  minute plus the lookback, every minute. When the watermark closes a window, each trade of its last minute takes the
  latest quote at or before it (`array_max` over a filter). The same rows in **12 s, then 6–7 s**: an event goes to
  1 + lookback / 60 windows, whatever the rate. One stateful operator, a trade's row appears when its minute closes
  (not a lookback later), and replays change nothing (`collect_set`).
* **`quote_lookback_s` ★ 120, not 5.** A tier-3 name gets a quote about every 40–70 simulated seconds. 98.9% of a day's
  trades have one within 120 s; the others have a row with nulls, so `trade_spreads` always has every trade.
* **No look-ahead.** market-sim's refreshed quote is stamped 1 µs after its trade, so "at or before" never takes it.
* The effective spread is 2·|price − mid|, exact in DECIMAL, and in basis points of the mid (median ≈ 47 bps).
* **`GET /spreads`** on the driver compares, for the minutes both queries have closed, the rows with the trades in
  the bars: equal without late trades. With them the bars drop every trade behind the watermark (the de-duplication
  does), the spread only those of closed minutes.
* **Three queries on one executor.** It now has 2 cores (2 task slots), and each query has its own FAIR scheduler
  pool, so a catch-up batch of one doesn't hold every slot. Measured locally at 200 events/s: 4–6 s per batch for bars
  and 5–8 s for the spread against the 10 s trigger, 1.1 GiB resident in the executor of the ≈ 1.4 GiB limit.
  `spread: false` turns the query off.
* **`bars_1m` has a `checkpoint` column** (so has `trade_spreads`): a restart without its checkpoint writes the same
  minutes again (R2), and a reconciliation compares one checkpoint's bars.

**Found in the verify (K.5b).**
* **A restart outlived its request.** "Restart now" answers once the old application is gone, and the driver can take
  longer to stop than Envoy's default route timeout (15 s). Axum drops a handler when its connection closes: the
  stream had been deleted, was never created again, and the action had no audit record. The BFF now runs a restart to
  its end whatever happens to the caller, and the HTTPRoute and oauth2-proxy give this one route 150 s (the BFF waits
  up to 120 s).
* **The kind host slept.** The Mac mini entered maintenance sleep about every 48 s when nothing held it awake, which
  freezes every node: 24 of 40 new connections failed, the KRaft controller kept moving, and the brokers refused a
  login because their cached Keycloak signing key had expired. With `caffeinate -i -s` running on the Mac, none of
  this came back. It is the likely cause of the gateway stalls, clock steps, controller churn and stray
  `Authentication failure`s seen since K.3b.

### 7.4 Batch reconciliation (K.5b)

`bars_batch.py` reads one simulated day of raw Parquet, de-duplicates on `event_id`, computes bars and compares them
with `bars_1m`:
* counts, `open`/`high`/`low`/`close`/`volume` exactly;
* VWAP within 1e-9 relative.

**Expected difference = late drops.** Streaming drops events behind the watermark; batch keeps them. So the
reconciler asserts equality only when `late_pct = 0`. Otherwise it asserts that the difference equals the dropped
rows (Spark's `numRowsDroppedByWatermark`), which is experiment S1.

**As built (K.5b).** `reconcile.py` is the job; `bars_batch.py` is its batch half (the raw reader, the lake's object
names, the day's bars into Iceberg `bars_1m_batch`, replacing the date's partition). Batch and stream share one
aggregation (`bars_stream.aggregate`), so a difference comes from streaming, not from a second formula.

* **A ledger, because the counters don't last.** `numRowsDroppedByWatermark` restarts at 0 with every driver, and the
  checkpoint keeps its last 100 batches (17 minutes). So the stream's listener records every micro-batch of `bars_1m`
  (offsets, watermark, input rows, dropped rows) under `checkpoints/ledger/bars_1m/<checkpoint>/`, 100 batches per
  object. A batch that runs again after a crash replaces its own line. A driver that dies between a batch's commit and
  its progress event leaves a hole in the batch ids; the comparison ends there and says so (a new checkpoint from
  `earliest` starts a new ledger).
* **Which trades were late is computed, then checked.** The raw rows carry their partition and offset (§7.1), so the
  ledger gives the micro-batch that read each one. Spark drops a row in batch *N* when its event time is at or before
  the watermark of batch **N − 1** (with several stateful operators, late rows are judged by the previous batch's
  watermark). The number of late rows per batch must equal Spark's own count, for every batch.
* **Three-way comparison.** Per bar: the batch job's (every trade), the same without the late trades, and the stream's.
  `equal` = the first and last are the same; `explained` = the last two are; anything else is `unexplained`. OHLC,
  volume and count compare exactly, VWAP within 1e-9.
* **`difference = dropped − in open minutes − other dates − duplicates`.** Spark counts rows per batch, not per date: a
  catch-up batch spans dates, a late trade can fall in a minute that isn't closed yet, and a producer's retry of a late
  trade counts twice. The report has each term; over a finished day they are 0 and the difference is Spark's number.
* **Only what both sides have finished.** Trades in batches whose offsets the lake covers without a gap (object names,
  like the console's coverage), and minutes the last of those batches had closed. Trades the stream never read (it
  started from `latest`, or stopped before) are counted apart.
* **Poison records** aren't in the lake (DLQ) but are in Spark's input rows: the report shows the number. Fewer input
  rows than lake rows would mean that retention removed records before Spark read them, and makes the result
  `unexplained`.
* **Checked in the build** with the real `market-sim`, `lake-sink`, Kafka and RustFS on a workstation: a day without
  late events, 117,042 trades and 21,198 bars, all equal; a day with 10% late events over four driver lives (two of
  them killed), 107,097 trades, difference 327 = dropped 327, 272 bars explained, 0 unexplained.
* **A local test** (`spark/test_reconcile.py`) runs the real bars query with late trades, retries, a restart and a day
  change, then breaks things on purpose: a changed bar, a wrong count, a hole in the ledger, a lake that is behind.

### 7.5 Lab consumers (Rust, K.4)

A deliberately plain, instrumented consumer for the group, backpressure and delivery experiments (owner request,
2026-12-20). It is the thing you stop, slow down and crash.
* **Shape.**
  * A StatefulSet `lab-consumer` of ★ 8 pods (`lab-consumer-0` … `-7`), so there are more instances than the
    6-partition topics have partitions (G4).
  * **Every instance starts stopped:** it runs, but it isn't in any group, at ~16 MiB.
  * The Lab area or a script starts whichever instances an experiment needs. Replicas never change, so Argo CD
    `selfHeal` has nothing to fight, and the pod names give stable `group.instance.id`s for static membership.
* **Per-instance control** (§5.1, §6):
  * **stop:** `close()`; the member leaves the group, so its partitions move at once;
  * **crash:** exit 137 without leaving. The partitions move only after `session.timeout.ms`, or never, if a static
    member returns in time;
  * **pause:** keeps the partitions, and lag grows;
  * **slow:** a processing delay per record. Past `max.poll.interval.ms`, the member is kicked out;
  * **crash_after:** crash after N records, which is mid-batch for the delivery experiments.
* **Settings** (shared, with per-instance overrides):
  * topic and group (★ `ex11.lab-consumer.demo`);
  * commit strategy: `auto` ★ (every 5 s), `before` processing (at-most-once), `after` (at-least-once), or
    `transactional` (consume-transform-produce into `<topic>.out`, a scratch topic; exactly-once);
  * `group_protocol` (`classic`, `consumer`) and assignor (range, round-robin, cooperative-sticky);
  * static membership; `session_timeout_ms`; `max_poll_interval_ms`.
* **Evidence.** Each instance writes the timeline to `ex11.lab.events.v1`:
  * assignment callbacks: revoked, assigned, lost, with the generation and timestamps;
  * commits: the offsets committed;
  * processed ranges: one record per partition per second, `{instance, generation, partition, first, last}`, not
    one record per event.

  From these and 2-second lag samples, the experiment scripts (§11.1) compute, per partition:
  * duplicates: overlapping ranges, meaning reprocessing after a rebalance;
  * gaps: holes, meaning loss;
  * time to reassignment;
  * the lag curve.

### 7.6 ch-sink: our own consumer into ClickHouse (Rust, K.7)

The plan's chain *simulation → Kafka → consumer application → ClickHouse*. It is the third K.7 ingestion path, next
to the ClickHouse Kafka engine (★, ClickHouse consumes Kafka itself) and Strimzi `KafkaConnect` with the ClickHouse
sink. D53 already named it; K.7 now builds it.
* **Same consumer framework as lake-sink** (`ex11-common`): group `ex11.ch-sink`, commit after write, pause/resume,
  and **the same deterministic batches** (§7.1).
* **Idempotent inserts.** Each batch is one `INSERT` into its own `ReplicatedMergeTree` table
  (`ex11_markets.trades_consumer`), with `insert_deduplication_token = <topic>/<partition>/<first>-<last>`. A
  replayed batch is dropped by ClickHouse, so at-least-once delivery gives effectively exactly-once rows. This is
  the lake-sink argument applied to a database.
* **Side by side.** Each path writes its own table (`trades_kafka_engine`, `trades_connect`, `trades_consumer`), so
  A3 compares them against the auditor under the same crashes.
* **Client and identity.** The `clickhouse` Rust crate (HTTP, RowBinary) over TLS. A ClickHouse user with `INSERT`
  on its one table, plus network access from the example namespace: both are part of K.7's grant to the ClickHouse
  tier (D51). `KafkaUser` `ex-11-kafka-markets-ch-sink`: Read trades, group `ex11.ch-sink`.
* **Lab area.** It gets a start/pause panel like lake-sink's.

**As built (K.7a: the Kafka engine and ch-sink; Kafka Connect and A3 follow below).**

```
                 ┌─► trades_queue (Kafka engine, a consumer per replica) ─► trades_kafka_engine ─► bars_1m
 trades topic ───┤                                        └─► trades_kafka_errors (what it refused)
                 └─► ch-sink ─► trades_consumer
```

* **Who owns what.** The platform owns the database `ex11_markets`, its three users and the Kafka collection (its
  ADR 0010; `clickhouse/manifests/access/files/30-ex11-markets.sql`). The example owns the nine tables and views
  ([schema.sql](crates/ch-sink/sql/schema.sql)). Teardown therefore empties the database but doesn't drop it.

  | User | May | Used by |
  |---|---|---|
  | `ex11_markets` | tables and views in the database; the Kafka collection | the Jobs of `deploy.sh` and `teardown.sh` (`ch-sink schema apply`, `drop`) |
  | `ex11_markets_ch_sink` | `INSERT` into `trades_consumer` | ch-sink |
  | `ex11_markets_console` | `SELECT` | the console |

* **Optional.** `deploy.sh` looks for the grant's Secret (`EX11_CLICKHOUSE=auto|0|1`). With it, it copies the
  credentials (ESO), creates the tables and adds the kustomize Component `manifests/clickhouse` to the Application
  (`source.kustomize.components`). A Component gets the parent's namespace, labels and image digests, which a second
  overlay wouldn't. Without it nothing of ClickHouse is deployed; only the unused Kafka identity exists.
* **One framework, two destinations.** lake-sink's consumer moved to `ex11_common::sink`. A `Destination` says how a
  batch is encoded and written. lake-sink's event names, counters and metrics didn't change.
* **ch-sink's batches are smaller:** ★ `rotate_s` 5 and `max_records` 10,000 (lake-sink: 300 and 50,000), so rows arrive
  within seconds. That is about 1.2 INSERTs a second for 6 partitions. All six close at the same boundary, so
  `insert_queue` is ★ 12: with lake-sink's 4, every rotation paused the consumer.
* **A backlog costs INSERTs, not rows.** A replay cuts the same 5-second batches, one INSERT each, one after the other:
  half an hour of backlog was about 2,400 INSERTs and took several minutes on an overloaded workstation. Adding
  ClickHouse to a lab with hours of retained trades takes correspondingly longer.
* **At the simulated night** (5 minutes without records) ch-sink's last batches stay open, as lake-sink's do, while the
  Kafka engine flushes by wall clock.
* **The deduplication window has to be set.** ClickHouse forgets a token after an hour by default, and a consumer that
  crashed between INSERT and commit may be down for longer. `trades_consumer` keeps 10,000 tokens for 7 days, the
  topic's retention.
* **`async_insert` is off for these INSERTs.** The platform's profile turns it on, and the server would then merge
  several batches into one insert.
* **Changing the batch boundaries needs a typed confirmation**, as for lake-sink: a replay across the change cuts other
  batches, with tokens ClickHouse doesn't know.
* **Tables sorted by (partition, offset).** Their purpose is to compare the paths, and duplicates or holes per partition
  are then a cheap in-order scan. They expire a day after the record's Kafka time, by whole partitions. The simulated
  time can't say how old a row is.
* **Bars add up per insert.** A block the Kafka engine delivers twice counts twice in volume, VWAP and `trade_count`;
  open, high, low and close don't change.
* **Exact reconciliation, on a moving stream.** The auditor's report now has, per partition, the first and last offset it
  read and how many records and poison records were between them. A path's table is complete up to its group's committed
  offset. So the console keeps the auditor's recent answers and compares each path with the newest one that its group has
  committed past. A difference is then a finding, never a delay. (K.7b: the answer also has to be 10 s old. One
  ClickHouse replica acknowledges an INSERT, and the count may run on the other one.)
* **Poison records.** The Kafka engine runs with `kafka_handle_error_mode = 'stream'`, else one bad record would stop it.
  ch-sink only counts them.

**Measured on a throwaway local kind cluster** (amd64, 3 brokers, 2 ClickHouse servers, real Keycloak tokens, ~40
trades/s; 2026-12-22):

| Check | Result |
|---|---|
| Kafka → table, both paths | p50 3.0 s, p99 5.5 s |
| ~9,400 committed records replayed through ch-sink (offsets rewound 4 minutes) | every INSERT accepted, **0 rows added** |
| ch-sink killed (cut off, then a forced delete) | equal to the auditor, 0 duplicates, 0 missing |
| a ClickHouse server deleted by force | ch-sink didn't notice. The Kafka engine's half of the partitions waited ~47 s (its session timeout), then both tables were equal |
| the workstation overloaded for minutes, every broker restarted several times (unplanned) | ch-sink: **0 duplicates** in 64,804 rows. The Kafka engine: **303 duplicates** in 65,185. Neither missed a record |
| lake-sink on the shared framework, killed with open batches | 6 batches per partition, no gap, no overlap |
| teardown | database empty, both groups deleted (the Kafka engine's after ~35 s) |
| 4,120 bars against a direct aggregation | all equal |
| ch-sink's memory; bytes per row on disk | peak 38 MB (limit 128 Mi); ~24 |

**Verified on the Mac** (arm64, Argo CD, `verify.sh` with its defaults; 2026-12-23):

| Check | Result |
|---|---|
| Kafka → table, on both replicas | Kafka engine p50 2.9 s, p99 5.4 s; ch-sink p50 2.7 s, p99 5.5 s |
| the same, after `verify.sh` stopped production and paused ch-sink | ch-sink's p99 17–23 s (its open batches wait for the next record); the Kafka engine's doesn't change |
| each table against the auditor: fresh, after ch-sink was killed, after a pause | equal every time (36,138 to 39,009 rows), 0 duplicates, 0 missing |
| ch-sink's memory | 17 MiB |
| deployed with `EX11_CLICKHOUSE=0` | no ch-sink, no page, no table |

**As built (K.7b: Kafka Connect).**

* **Where it runs.** Strimzi's operator runs `KafkaConnect` `ex11` (one worker, pod `ex11-connect-0`) and `KafkaConnector`
  `trades` in this namespace, as the platform's P10 allows. They are a Component of their own (`manifests/connect`,
  `EX11_CONNECT=auto|0|1`), because the JVM costs as much memory as the rest of the example. Argo CD has health checks
  for both kinds, so `deploy.sh` waits until the connector runs.
* **The image** is Strimzi's Kafka image plus ClickHouse's sink 1.7.0, pinned by checksum. A jar is outside `cargo deny`,
  so `connect/java-libraries.tsv` lists the 24 libraries in it with their licenses, and the build fails if the jar
  contains anything else. One of them is a data file under MPL-2.0 (the Public Suffix List in Apache's HTTP client),
  shipped unchanged with its license.
* **How the sink tries to deliver exactly once.** Before and after each INSERT it writes the batch's first and last offset
  to `connect_state`, a `KeeperMap` table inside ClickHouse Keeper, with "before" or "after". It also names the INSERT
  with a deduplication token. After a crash it compares what Kafka delivers again with that one stored range.

What the configuration has to get right (each point was wrong at first, or was tested by getting it wrong):

| Setting | Why |
|---|---|
| `fetch.min.bytes`, `fetch.max.wait.ms` | The sink inserts what one `poll()` returns. With Kafka's defaults that is an INSERT and two Keeper writes for every few trades |
| `max.poll.records` 20,000 | A replay has to arrive as one batch. In polls of 10 records, a crash inside an INSERT left **10 records only in the dead-letter topic** |
| `tolerateStateMismatch: true` | With the default, polls of 10 records and a crash, the task **stopped for good**, although every record was in the table |
| `errors.tolerance: all` with a dead-letter topic | One record that isn't JSON would stop the task. But it also covers the sink's own give-ups, which is why the dead-letter topic belongs in every count |
| the timestamp as text | `best_effort` parsing, which the RFC 3339 times need, reads epoch milliseconds as seconds: every row landed in the year 9999 and would never have expired |
| `client_version: V2` | The option isn't called `clientVersion`, and Connect doesn't complain about names it doesn't know |
| `offset.flush.interval.ms` ★ 15 s | What a crash delivers again. In production, make it shorter than the time between two batches (below) |

* **It can't check a record.** Truncated JSON goes to the dead-letter topic, but well-formed JSON that is no trade becomes a
  row. The console counts such rows apart from the reconciliation.

**A3: is it exactly once?** Yes while records keep coming, also when the JVM is killed at the worst moment: the rows are in
the table and the state still says "before". **No when the topic goes quiet.** The sink then stores the batch in flight a
second time:

```
committed 21088        in flight 21124–21128: INSERT with the token "…21124-21128", state "before"
                       ✗ killed; the rows are in the table
Kafka delivers again   21088–21128, and nothing after it
the sink inserts       21124–21128, but with the token "…21088-21128"  → ClickHouse has never seen it
```

It names the INSERT after the batch that Kafka delivered, and inserts only the part from its stored range. If records follow,
the delivered batch reaches past that range, and the sink splits it exactly there: the token is the old one again. So the
gap needs a crash inside an INSERT, an earlier batch that isn't committed yet, and no new record. A simulated night is
enough. ch-sink can't fail like this: its batches are cut by record time, so their names don't depend on what Kafka
delivers together. Found by reading `Processing.java` of 1.7.0, then reproduced; not reported upstream yet.

**Measured on a throwaway local kind cluster** (amd64, 3 brokers, 2 ClickHouse servers, Argo CD, the real login; ~40
trades/s; 2026-12-23). A3 held all its checks. Rows written twice / missing:

| Path | Killed with open batches | + Connect killed inside an INSERT, twice | Without the brokers for 60 s |
|---|---|---|---|
| ch-sink | 0 / 0 | 0 / 0 | – |
| Kafka Connect, exactly once | 0 / 0 | 0 / 0 | – |
| Kafka Connect, at least once (the control) | 274 / 0 | 1,426 / 0 | – |
| the Kafka engine | – | – | 5 / 0 (51 in another run) |
| lake-sink (S3) | no gap, no overlap | – | – |

| Check | Result |
|---|---|
| the quiet topic | 2, 5, 5 and 14 rows twice in four runs: always the whole batch in flight |
| a crash of the worker | records flow again after 40–50 s |
| Connect's memory | 0.5 GiB, peak 0.65 GiB; 0.84 GiB while it caught up on a backlog (limit 1 GiB) |
| `EX11_CONNECT=0` on a running example | Argo CD removes Connect, the console shows two paths; switched on again, the sink continued where it was |
| teardown | database, groups and topics gone; in Keeper only the empty parent node of the state table |

**Verified on the Mac** (arm64, Argo CD, `verify.sh` with its defaults, A3 with `EX11_DISRUPTIVE=1`; 2026-12-23):

| Check | Result |
|---|---|
| Kafka → table | Connect p50 3.1 s, p99 5.4 s (Kafka engine 2.7 and 5.5 s, ch-sink 3.4 and 7.4 s) |
| each table against the auditor: fresh, after ch-sink was killed, after Connect was killed inside an INSERT, after a pause | equal every time, 0 duplicates, 0 missing |
| A3 | all 8 checks held. Rows twice: ch-sink 0; Connect exactly once 0, as the control 1,943; the Kafka engine 108. Nothing missing |
| A3, the quiet topic | hit on the first try: the 2 rows in flight are in the table twice |
| Connect's memory | about 0.5 GiB, of which the JVM's own at most 0.6; peak 0.83 GiB with the page cache, while it starts (limit 1 GiB) |

* **How to kill it at the right moment.** "Before" lasts 65–95 ms per batch on the amd64 workstation, but only 10–35 ms on
  the Mac. `connect_crash` (`lib.sh`) watches the state from inside the worker's pod over one connection, a look every
  4–8 ms. It kills after half the time that "before" lasts, which `connect_delay` measures first on 8 batches. The fixed
  35 ms of the build always came too late on the Mac. A new connection per look took 65–107 ms, and missed the moment.
  Afterwards it reports whether the rows had landed.
* **`KafkaConnect` needs its Secrets first.** Strimzi gives up on it at once if `kafka-cluster-ca` is missing. The
  connector's own reconciliation then holds the operator's lock while it waits for a REST API that isn't there, so the
  next tries are skipped. One deployment on the Mac lost this race and got its worker only after 8 minutes. The CA's copy
  now syncs in earlier waves than everything else ([kafka-ca.yaml](manifests/kafka-ca.yaml)).
* **Deleting and re-creating `KafkaConnect` can take 5 minutes.** If the operator is waiting for a worker pod when the
  resource is deleted, it handles the new one only after that wait has timed out. It recovers by itself.
* `trades_connect` keeps the rows that A3 made appear twice until its repair (`ch-sink schema repair`,
  `OPTIMIZE … DEDUPLICATE`). `bars_1m` keeps what a repeated block of the Kafka engine added.

**Lab consumers (K.4b, found in the build).**
* **A supervisor, so a crash is a real exit.** The container runs `lab-consumer`, which runs the consumer as a
  child process (`lab-consumer worker`). A crash is that child's exit 137: no LeaveGroup, no commit, its TCP
  connections gone. The supervisor starts a new worker a second later, which stays out of the group until the spec
  changes. Letting the kubelet restart the container instead would have made G6's timing depend on CrashLoopBackOff
  (10 s, 20 s, 40 s… within 10 minutes), so a sweep's third crash couldn't have returned within the session timeout.
  SIGTERM reaches the supervisor, which closes the worker's stdin: the worker commits and leaves.
* **The crash's evidence goes to a file first.** Writing the last processed ranges and the crash marker to Kafka
  before exiting took ~100 ms, and librdkafka's auto-commit timer fired inside that window once: the crash showed
  no duplicates because everything processed had just been committed. Now the crash writes them to
  `/tmp/ex11-<instance>-crash.json` and exits at once; the next worker publishes them with their original times
  and reports `crashed_generation` in its status. A commit callback the dead worker never served is simply missing
  from the timeline, so the results file derives the work lost to the crash from the duplicates (duplicates ÷ rate),
  not from the last `committed` event.
* **Batches, revokes and ranges.** A batch is about a second of processing (`1000 / processing_delay_ms` records, at
  most 500), so spec changes apply within a second. A revoke served while a batch is being polled drops that batch's
  records of the revoked partitions (the new owner reads them from the committed offset), and `commit: auto` commits
  what it stored before the partitions move. A `processed` range is what one consumer session read in order: a jump
  inside it (a transaction marker, a deleted record) is not a gap; gaps are holes between ranges.
* **KIP-848 static members can't come back early.** With the consumer protocol, a static member that crashed and
  returns before its old member's session expired is refused with the fatal `UNRELEASED_INSTANCE_ID`; the classic
  protocol hands its partitions straight back. The worker closes a fatally failed consumer and joins again every 5
  s: it gets its partitions back (unmoved) once the broker's `group.consumer.session.timeout.ms` (45 s) expired.
  That's G6's `--variant static --protocol consumer`.
* **A crashed transaction stalls `read_committed` readers.** With `commit: transactional`, a crash leaves the
  transaction open, so the output's last stable offset stays at its first record until the broker aborts it
  (`transaction.timeout.ms`, librdkafka's 60 s): a `read_committed` reader of `<topic>.out` saw 2,500 of 20,000
  records for a minute, then exactly 20,000 (`read_uncommitted`: 20,500, the aborted batch included). The crashed
  instance stays out of the group, so it doesn't fence its own transactional id until it is started again.
* **A crash during a cooperative rebalance stalls the second round.** `crash_after` hit right after `-0` revoked
  partitions for a joining `-1`: the follow-up round waited for the dead member's session timeout before `-1` got
  anything.
* **Memory.** Idle (a control reader and a status producer) a worker used 29 MB RSS in a debug build, 34 MB in a
  group; the limit is 96 Mi (request 32 Mi) until the verify session measures the release build on the Mac.

## 8. Kind budget

**Measured on the Mac (2026-12-20, read-only):**
* **One VM.** Docker Desktop has 14 CPUs and 39.1 GiB, shared by all four kind nodes; each node reports the whole
  VM as its allocatable.
* **Usage.** Working set 29.5 GiB, so **≈ 9 GiB of memory headroom** (plan on ~8 GiB). Requests are 18.2 GiB and
  6.1 CPUs; actual CPU use is about 1 core, so CPU is not a constraint.
* **Kafka.** The 3 brokers use ~1.1 GiB each (no resource limits; `-Xms128M`). The platform's own Kafka data is
  27 MiB per broker, almost all of it KRaft metadata. The log directories sit on the VM disk, with 899 GB free.

**Load and universe size (owner question, 2026-12-20).**
* **The universe barely changes the load.** Kafka, sink and Spark input load follow `rate` (★ 200 events/s ≈ 60 KB/s
  before compression, at brokers now idling at ~15m CPU). The generator's cost per instrument is tiny: 500 names at
  10× are 5,000 price updates a second.
* **What the universe size does change:**
  * Spark state;
  * bars per wall second: at most `universe × speed / 60`, so ≤ 17 at 100 names and ≤ 83 at 500;
  * the activity per name. At 50 trades/s and 10× there are 300 trades per simulated minute: with 100 names that's
    ~3 a minute each (tier 1 ≈ 18), but with 500 most tier-3 names have empty minutes.
* So **★ 100 names** is both lighter and more realistic at this rate. 500 still fits, and so does 1000; the knobs
  in §3.1 make all three a deploy-time or live choice.
* **Memory is the real limit.**
  * Steady state ≈ 0.85 GiB (lab consumers idle); one Spark application adds ≈ 2.8 GiB, so the peak is ≈ 3.7 GiB
    of ~8 GiB.
  * Cruise Control, when switched on, adds ≈ 0.2 GiB (measured in K.6b; the request is 320 Mi).
  * A second concurrent Spark application would leave ~2 GiB, hence `spark.max_concurrent` ★ 1.

**Kafka disk per broker** (RF 3 on 3 brokers: every broker holds every partition). The worst case is
`retention.bytes` plus one active segment per partition, **whatever the bytes per event**:

| | Worst case |
|---|---|
| trades 6 × (24 + 8) MiB | 192 MiB |
| quotes 6 × (24 + 8) MiB | 192 MiB |
| bars 3 × 12 MiB + DLQs 3 × 12 MiB + audit 20 MiB + events 20 MiB + compacted ≈ 8 MiB | 120 MiB |
| scratch (BFF cap; raisable to 256 MiB for large runs, then ≈ 745 MiB in total) | 64 MiB |
| **lab total** | **≈ 570 MiB**, plus the platform's 27 MiB |

* **Replay window.** Bytes per event set how many hours `retention.bytes` holds (measured in §3.1). At the defaults
  (200 events/s, `linger.ms` 500 ms, so ~4 trades and ~12 quotes per batch):
  * trades ≈ 140 B/event → 24 MiB per partition ≈ **6 h**;
  * quotes ≈ 70 B/event → ≈ **4 h**.

  The lake keeps the long history; Kafka keeps the replay window. At `rate` 2,000 the window shrinks (less than 10×,
  because fuller batches compress better), and the disk stays capped.
* **Soft limit.** The volumes are local PVs on host bind mounts (`/opt/strimzi-kafka-data/node-N`). Their 1 Gi is a
  scheduling label, not a quota: the log directories see the VM's 899 GB. A full log directory would take a broker
  offline, so the budget is still kept. Growing the volumes stays a separate platform PR, and none is planned.

**Compute** (requests; limits about 4× CPU, 2× memory):

| Component | Replicas | CPU | Memory | When |
|---|---|---|---|---|
| market-sim | 1 | 100m | 128 Mi | always |
| kafka-console (BFF + SPA) | 1 | 100m | 128 Mi | K.2+ |
| oauth2-proxy | 1 | 10m | 32 Mi | K.2+ |
| lake-sink | 1 (2 in experiments) | 100m | 256 Mi | K.4+ |
| market-auditor | 1 | 50m | 128 Mi | K.4+ |
| lab-consumer | 8 (stopped until used; ~16 Mi each idle, §7.5 for the measured) | 10m each | 32 Mi each (limit 96 Mi) | K.4+ |
| ch-sink | 1 | 50m | 64 Mi | K.7 |
| Kafka Connect | 1 (optional, `EX11_CONNECT`) | 100m | 640 Mi (limit 1 Gi) | K.7b |
| Spark streaming (driver + 1 executor, `1g` each; the executor may use 2 cores, K.5b) | on demand | 0.45 (limit 3) | ≈ 2.8 Gi | K.5+, started from the console |
| Spark batch | on demand | 0.45 (limit 3) | ≈ 2.8 Gi | runs and exits; not concurrently with streaming unless `spark.max_concurrent` is raised |
| Kafka Exporter (platform) | 1 | 50m | 64 Mi | P8 |
| Cruise Control (platform) | 1 | 100m | 320 Mi | P9, off by default, switched at runtime |

Steady state without Spark is ≈ 0.5 CPU and ≈ 0.85 Gi (lab consumers idle), and with Kafka Connect ≈ 1.5 Gi.

**Lake growth.** Trades as Parquet are ~25–40 B/row, about 150 MB per day of continuous running (quotes would add
~3×). RustFS data is never wiped by cluster rebuilds; `teardown.sh` deletes the bucket.

**Shared cluster.** Experiments that kill or stop brokers (D1, D2, O1, O2, O4) also disrupt the platform's Kafka consumers. All three
nodes are combined controller + broker nodes, so two of them down also loses the KRaft quorum, and that's part of
what D2 shows. These scripts require `EX11_DISRUPTIVE=1` and restore the cluster in an exit trap. To keep a broker
down, they cordon its node and delete the pod: local-PV affinity keeps it Pending. Plan step **K.6b** runs them,
with P9, in a session of their own; K.6a runs every other K.6 experiment (planning review, 2026-12-20).
How they protect the cluster is in §11.1, "As built (K.6b)".

## 9. Platform prerequisites (PR list)

One platform PR in K.1 (P1–P7) avoids repeated `helm upgrade argocd` and realm syncs. P8 lands with K.2, P9 with
K.6b, P10 before K.7b.

| # | Step | Files (platform) | Change | Why |
|---|---|---|---|---|
| P1 | K.1 | `environments/kind/spark/manifests/prereq/namespaces.yaml`, `spark/operator-values.yaml` | Create namespace `ex-11-kafka-markets` (label `platform.archistrate.dev/trust-bundle: "true"` for the RustFS CA); add it to `workloadResources.namespaces.data` | The Spark chart renders the `spark` ServiceAccount + RoleBinding into it, so it must always exist (the ADR 0008 pattern). `deploy.sh` adds only Argo CD's Role and never deletes it |
| P2 | K.1 | `kafka/manifests/cluster/kafka-cluster.yaml`, `kafka-ca-readers.yaml` | `internal` listener `networkPolicyPeers`: the example namespace (all pods). `kafka-cluster-ca-reader` RoleBinding: `ex-11-kafka-markets/external-secrets-kafka-ca` | The only in-cluster listener admits named namespaces; clients need the cluster CA. Expect a NetworkPolicy update only; confirm that the brokers don't roll |
| P3 | K.1 | `rustfs/manifests/networking.yaml`, `rustfs/manifests/prereq/web-identity.yaml` | S3 allow-list: the example namespace. Opt-ins: `ex-11-kafka-markets_lake-sink`, `_spark`, `_kafka-console` | Cluster-side, Argo-managed with `selfHeal`, so `deploy.sh` can't patch them. Buckets and policies stay imperative (`grants.txt` is additive-only, but teardown must delete) |
| P4 | K.1 | `environments/kind/bootstrap/values.yaml` (`examples` project), then `helm upgrade argocd` | Whitelist `apps/StatefulSet`, `external-secrets.io/SecretStore`, `monitoring.coreos.com/PodMonitor` | Static membership needs stable ids; the CA copy needs a SecretStore; the auditor and sink export metrics. RBAC stays outside the project (`00-smoke`'s negative check keeps passing) |
| P5 | K.1 | `keycloak/manifests/realm-import.yaml` + the live realm (platforms/keycloak "Updating an existing realm") | Roles `kafka-viewer`, `kafka-admin`; groups `kafka-viewers`, `kafka-admins`; `microprofile-jwt` scope mappings; `platform-admin` in `kafka-admins` | D54 roles, product-wide |
| P6 | K.1 | `kind/scripts/lib-hosts.sh` | `kafka-lab.$KIND_DOMAIN` in `KIND_HOSTNAMES` | The managed hosts block (the Let's Encrypt wildcard and the wildcard DNS record already cover the name) |
| P7 | K.1 (used in K.5) | `polaris/manifests/networking.yaml` (NetworkPolicy `polaris-server`) | Add the example namespace to the namespaces allowed on :8181 (today `spark`, `polaris`, `kgateway-system`) | Spark drivers in the example namespace call the Iceberg REST catalog in-cluster. Found live on 2026-12-20 |
| P8 | K.2a | `kafka/manifests/cluster/kafka-cluster.yaml`, `kafka/values.yaml`, `products/kafka/monitoring/`, two wave-2 elements in `applicationsets/kind-kafka.yaml`, `monitoring/manifests/networking.yaml` | `metricsConfig: strimziMetricsReporter` (allow-list regex), `kafkaExporter` (every non-internal topic, every group; image from the GHCR mirror), the upstream dashboards `strimzi-kafka`, `strimzi-kraft`, `strimzi-kafka-exporter` (`kind-kafka-monitoring`) and a PodMonitor rendered only when its CRD exists (`kind-kafka-podmonitors`); Prometheus admits the console pod (ADR 0010 monitoring row). **As built:** the OAuth dashboard is left out (its metrics exist only through the JMX exporter) | The console's data and history, and the operations experiments. Changing `metricsConfig` rolled the brokers once (verified, 2026-12-20) |
| P9 | K.6b | `kafka/manifests/cluster/` (kustomize), `applicationsets/kind-kafka.yaml`, new `scripts/kafka/cruise-control.sh` | **Cruise Control as a runtime switch, off by default** (owner decision, 2026-12-20). Details below | `KafkaRebalance` for O2; ≈ 0.2 GiB while on |
| P10 | K.7b | `kafka/values.yaml` (`watchNamespaces`), `bootstrap/values.yaml` (`examples` project), then `helm upgrade argocd`; workloads `images.yaml` | ★ The Strimzi operator also watches `ex-11-kafka-markets` (a new ADR 0010 row); whitelist `kafka.strimzi.io/KafkaConnect` and `KafkaConnector`; a Connect image with the ClickHouse sink plugin, built by the ADR 0002 pipeline (multi-arch, digest-pinned), carrying the plugin's notices (ADR 0002 decision 8; `cargo deny` doesn't cover a jar, so its license is checked explicitly) | Strimzi watches only `kafka` today, so a `KafkaConnect` in the example namespace would be ignored. Strimzi's `spec.build` would need registry push credentials in the cluster. Alternative: a central Connect cluster in `kafka` that the example only configures. Planning review, 2026-12-20. **As built** (owner's OK for the example's namespace, 2026-12-23), more than planned: the Kafka tier now creates the namespace, because on a fresh cluster Strimzi's chart would wait for Spark's tier for ever; ClickHouse allows `KeeperMap` and has the user `ex11_markets_connect`, which the exactly-once mode needs |

**P9: how the Cruise Control switch works.**
* **Why a new mechanism.** Strimzi configures Cruise Control inside the `Kafka` CR (`spec.cruiseControl`), so it
  can't be a separate tier or element. The platform's switches today are whole tiers (`quickstart.sh --without`) or
  Git edits (Spark Connect is commented out).
* **The component.** A kustomize Component, `kafka/manifests/cluster/components/cruise-control/`, patches in
  `spec.cruiseControl` (resources, broker capacity) and nothing else.
* **The switch.** `scripts/kafka/cruise-control.sh on|off|status` adds or removes that component in
  `spec.sources[0].kustomize.components` of the generated Application `kind-kafka-cluster`, then waits until the
  `Kafka` CR is Ready and the Cruise Control pod is up (or gone).
* **Why the ApplicationSet keeps the patch.** `ignoreApplicationDifferences` on exactly that JSON path, so the
  ApplicationSet doesn't revert it. The Kafka CR itself still comes from Git, so `selfHeal` keeps working.
* **Cost.** Switching either way **rolls all three brokers once**: Strimzi adds or removes its metrics reporter.
  That's safe with RF 3 and `min.insync.replicas` 2, but it's a shared-cluster event, so experiment O2 needs
  `EX11_DISRUPTIVE=1`.
* **Lifetime.** The switch isn't persisted. A cluster rebuild starts with it off, like the default.
* **RollingSync doesn't sync it, so the script does** (K.6b, on Argo CD v3.5.2 in a local kind cluster with the real
  manifests). The ApplicationSet keeps the changed field, also after a reconcile and a restart of its controller, but
  the Application stayed `OutOfSync` for as long as we watched: RollingSync reacts to a new Git revision, not to a new
  spec (argoproj/argo-cd#30556). The script therefore starts the sync operation, as `cnpg-backups.sh` does, and the Git
  switch planned as the fallback isn't needed.
* **As built.** On: 3 minutes, off: 4 minutes (local); 2 minutes each on the Mac. Cruise Control uses about 200 MiB, not 0.75 GiB. `off` also
  deletes its three topics.

**Checked live on 2026-12-20 (previously open):**
* Prometheus already selects PodMonitors in every namespace, but only those labelled
  `release: kube-prometheus-stack`. The example's PodMonitors carry that label, so no platform change is needed.
* Polaris doesn't admit the example namespace, which became P7.

The K.1 PR also adds **platform ADR 0010, "Data-plane grants for application namespaces"** (owner decision: a new
ADR, not an amendment; 0009 is reserved for ClickHouse, platform plan C.0). It extends ADR 0008 from kagent to the Kafka, Spark, RustFS and Polaris tiers: the platform
owns the namespace and lists it once per tier. Phase 1
generates these grants from tenant claims.

## 10. Layout, harness and teardown

```
examples/11-kafka-markets/
  README.md  DESIGN.md  LAB.md  deploy.sh  verify.sh  teardown.sh  lib.sh
  prereq/      argocd-rbac.yaml, console-rbac.yaml (both namespaces), kafka-topics.yaml, kafka-users.yaml,
               keycloak-clients.yaml   (secrets are generated by deploy.sh, never committed)
  manifests/   kustomization.yaml (images pinned by digest), market-sim, kafka-console, oauth2-proxy, lake-sink,
               market-auditor, network-policies, httproute, kafka-ca (SecretStore + ExternalSecret), spark-jobs
               ConfigMap, schemas ConfigMap, podmonitors
  schemas/     *.v1.json + fixtures/{valid,invalid}/
  clickhouse/  credentials.yaml: the ClickHouse users' Secrets through ESO (K.7a, applied only with the tier)
  manifests/clickhouse/  a kustomize Component: ch-sink and the console's ClickHouse settings (K.7a)
  crates/      market-sim, kafka-console, lake-sink, market-auditor, lab-consumer, ch-sink (K.7a), ex11-lab,
               ex11-common (Kafka config, CloudEvents, control, consumer framework, timeline events)
  console/     the SPA (React + TypeScript, Vite); the BFF is crates/kafka-console (Rust, axum; serves the
               built SPA), so UI-only changes retag only the console image
  spark/       bars_stream.py (K.5a; kustomization.yaml makes ConfigMap ex11-spark-jobs), test_bars_stream.py (local
               test in the platform image), bars_batch.py, reconcile.py, test_reconcile.py (K.5b)
  experiments/ lib.sh (§11.1 levers + evidence), framework.sh (checks and results file), one script per experiment,
               run-all.sh (by theme or id),
               results/<id>/<UTC>.md (generated; selected ones are quoted in LAB.md)
```

* **Images (ADR 0002).** `ghcr.io/archistrate/workloads/examples/11-kafka-markets/services` holds all the Rust
  service binaries; `…/kafka-console` holds the BFF and the SPA. Both are multi-arch, built on native amd64 and arm64
  runners, and digest-pinned in `manifests/kustomization.yaml`.
* **Rust workspace.** K.1 adds the root `Cargo.toml` workspace (§3.2 of the plan), so CI's existing cargo gate turns
  on. `ex11-common` is harvested into `libs/rust/ae-events` in Phase 4.
* **New `_lib` helpers.**
  * `rustfs.sh` (K.1): bucket and policy ensure/delete, leftovers;
  * `kafka.sh` (K.1): run an `ex11-lab` Job as a given identity, and wait for `KafkaTopic`/`KafkaUser` readiness;
  * `oidc.sh` (K.2): scripted code-flow sign-in;
  * `polaris.sh` (K.5a, with `polaris.py`): the Iceberg namespace, a principal and catalog role per grant (`rw` or
    `ro` on that namespace only), the realm roles and client-level scope mappings, and their deletion. Polaris calls
    run in a one-shot pod in `polaris` with the root credentials, like the platform's polaris-config Job.

**verify.sh grows per step:**
* **K.1:**
  * offsets advance on all 6 partitions of trades and quotes;
  * a sample of `security_id`s always maps to the same partition, which equals `murmur2(key) mod 6` (cross-checked
    with the Java formula);
  * the Kafka denials of §4.1;
  * the schema fixtures pass and fail as labelled.
* **K.2a:** the viewer signs in through oauth2-proxy and walks cluster (quorum, active controller) → topic → partition
  through the BFF API; the admin is `kafka-admin`; `nobody` → 403 at oauth2-proxy; the BFF itself refuses a missing,
  malformed or foreign-client token (401).
* **K.2b:** messages by offset, timestamp and key; the live tail; lag per partition for a running group.
* **K.3–K.5:** the "done when" checks of each step, run against the API and the auditor's `/report`. K.4b runs
  `experiments/G6.sh` short (20,000 events) as a stop and as a static member's crash.

**teardown.sh order.** Each step is idempotent. The BFF's identity is deleted last but one, because it is needed to
clean up and to prove the cleanup.
1. `ex_guard`. Delete the BFF-created `SparkApplication`s (label selector) and wait for the driver pods to go.
2. Delete the Application (cascade); the components stop. Then drop the ClickHouse tables and views, as their owner
   (K.7a, only if the platform granted the database).
3. Run an `ex11-lab` Job as the BFF identity: delete the consumer groups `ex11.*` (Kafka keeps empty groups'
   offsets for 7 days otherwise), ClickHouse's `clickhouse.ex11_markets`, and the `ex11.scratch.*` topics.
4. Delete the `KafkaTopic`s, then re-run the Job until `ex11.*` lists nothing.
5. Delete the Iceberg tables and namespace, and the Polaris principal (K.5+). Delete the bucket and policies
   (`_lib/rustfs.sh`).
6. Delete the `KafkaUser`s, `KeycloakOIDCClient`s, Secrets, throwaway users and Argo CD's Role.
7. `ex_leftovers`. `ex_extra_leftovers` covers Keycloak clients, roles and users, the bucket and policies, the Kafka
   topics and groups seen in step 4, and the Polaris objects.

**Known residue, not checkable without admin Kafka access:** transactional ids expire after
`transactional.id.expiration.ms` (7 days). The README documents this, as E.1b documents session expiry.

## 11. Experiments mapped to the book

*Kafka: The Definitive Guide*, 2nd ed. (Shapira, Palino, Sivaram, Petty). Chapters: 3 Producers, 4 Consumers,
5 Managing Kafka programmatically, 6 Kafka internals, 7 Reliable data delivery, 8 Exactly-once semantics, 9 Building
data pipelines, 10 Cross-cluster mirroring, 11 Securing Kafka, 12 Administering Kafka, 13 Monitoring Kafka, 14 Stream
processing. The owner confirmed these against their copy on 2026-12-20.

**Break it on purpose** (owner request, 2026-12-20). Watching the system work teaches little. Every experiment runs
in six stages, and the script does stages 2–5:
1. **Predict.** Write the hypothesis first.
2. **Set up.** Start from a known state: a seeded run into a fresh scratch topic, or the live pipeline.
3. **Break.** Inject one fault with a lever from §11.1.
4. **Observe.** Evidence is collected automatically.
5. **Restore.**
6. **Explain.** You write the explanation in the results file; the file prompts for it.

**The owner's six themes:**

| Theme | What you should understand | Experiments |
|---|---|---|
| Partitioning | How keys affect ordering and parallelism | G7 (keys vs no keys), G1 (hot key), G2 (adding partitions), G4 (parallelism capped by partitions) |
| Consumer groups | How consumers share partitions and rebalance | **G6** (stop one of two consumers), G3 (eager vs cooperative vs KIP-848), G5 (static membership) |
| Backpressure | What happens when processing falls behind | B1 (burst), B7 (slow consumer evicted), B4 (sink pause), B2 (quotas), B3 (producer buffer), B5 (Spark), B6 (batching) |
| Delivery guarantees | How duplicates, retries and failures affect correctness | D1–D5, D6 (consumer commit strategy × crash) |
| Broker failures | How replication and leader elections affect availability | O4 (leader failover window), O1 (ISR shrink/expand), D2 (`min.insync.replicas`, quorum), O2 (leader skew) |
| Replay | How consumers recover or reprocess historical events | R1–R4, G6's restart (resume from committed offsets), S3 (Spark checkpoint) |

| ID | Theme | Hypothesis → assertion | Knob | Observed with | Ch. | Step |
|---|---|---|---|---|---|---|
| D1 | Delivery | acks=0/1 lose records when a leader dies whose followers had fallen behind, although the producer was told they are written (acks=1); acks=all + idempotence loses and duplicates none | `delivery`, `acks` × the leader cut off from its followers, then SIGKILL (disruptive) | records confirmed vs in the topic; the new leader's first offset vs where the old one cut its log | 3, 7 | K.6b |
| D2 | Delivery | `min.insync.replicas=2`: one broker down → writes succeed; a second one stopped → `NOT_ENOUGH_REPLICAS` for acks=all, acks=1 still accepted, and, with combined nodes, quorum loss. If the second one vanishes instead, nobody can shrink the ISR: timeouts, not `NOT_ENOUGH_REPLICAS` | cordon + delete 1, then 2 brokers; `--second cut` (disruptive) | write probe at both acks, quorum view | 7 | K.6b |
| D3 | Delivery | Aborted transactions are invisible to `read_committed`, visible to `read_uncommitted`; LSO holds back lag | `ex11-lab tx-copy --abort-every N` | console tail at both isolation levels | 8 | K.6a |
| D4 | Delivery | A transactional generator killed mid-step resumes with no gaps or dups; the idempotent mode shows bounded dups | `delivery=transactional` vs `idempotent`, `kill -9` | auditor | 8 | K.6a |
| D5 | Delivery | A sink killed mid-batch leaves no gaps and no overlapping objects; wall-clock rotation (negative control) overlaps | kill the sink; `--rotate-wall-clock` | object list, auditor vs lake | 7, 9 | K.4 |
| D6 | Delivery | With `crash_after` mid-batch: committing `before` processing loses the in-flight records, `after` reprocesses them, `transactional` does neither for `read_committed` readers of the output | lab consumer `commit`, `crash_after` | processed ranges vs committed offsets; audit of the output | 4, 7, 8 | K.6a |
| R1 | Replay | Rebuilding from a timestamp reproduces the window: the sink's group reset in the console (into a new prefix), and Spark's `startingOffsetsByTimestamp` (into a new Iceberg table) | timestamp | object and row-level diffs | 4, 12 | K.6a |
| R2 | Replay | A restart with its checkpoint has no dup rows; without it, `latest` leaves a gap and `earliest` duplicates | delete the checkpoint | Iceberg counts | 14 | K.5a |
| R3 | Replay | Re-running a seed and date reproduces the day (content hash without `ingest_time`) | backfill into `ex11.scratch.replay` | hash compare | 8 | K.6a |
| R4 | Replay | `DeleteRecords` and retention move the log start; resetting before it hits `OFFSET_OUT_OF_RANGE` → `auto.offset.reset` | console delete-records | log start offset, consumer logs | 4, 6 | K.3 |
| B1 | Backpressure | A 10× burst grows lag, which drains at (consumer − producer) throughput | `rate` × 10 for 2 min | lag over time | 4 | K.6a |
| B2 | Backpressure | A producer byte-rate quota throttles without errors | `KafkaUser.spec.quotas` | `throttle_time`, produce latency | 3 | K.6a |
| B3 | Backpressure | A small producer buffer under a quota blocks, then fails with `QUEUE_FULL`; block vs drop policy | `queue.buffering.max.kbytes`, policy | generator counters | 3 | K.6a |
| B4 | Backpressure | Pausing the sink grows lag; resuming drains it | upload delay, queue size | lag, `pause` count | 4 | K.4 |
| B5 | Backpressure | `maxOffsetsPerTrigger` bounds the batch size and keeps batch duration under the trigger | Spark option | query progress | 14 | K.5a |
| B6 | Backpressure | `linger.ms` 0 → 1000 ms fills batches: on-disk bytes per event fall from ~414 to ~61 (with headers) while end-to-end latency rises by about the linger | `linger_ms` (control topic) | `DescribeLogDirs` growth ÷ records, auditor latency | 3 | K.6a |
| B7 | Backpressure | A consumer slower than `max.poll.interval.ms` is evicted, its partitions move, and it rejoins: a rebalance loop with duplicates. Raising the interval or lowering `max.poll.records` ends it | `max_poll_records`, `processing_delay_ms` | rebalances per minute on the timeline, duplicates | 4 | K.6a |
| S1 | State | Watermarks drop events later than the watermark; reconciliation differs by exactly that many rows | `late_pct`, watermark | `numRowsDroppedByWatermark`, reconciler | 14 | K.5b |
| S2 | State | State size grows with the watermark delay and is bounded by TTL | watermark, TTL | state metrics | 14 | K.6a |
| S3 | State | A driver killed mid-batch recovers from the checkpoint with no duplicate Iceberg rows | delete the driver pod | Iceberg counts | 14 | K.5a |
| S4 | State | Compaction keeps the latest value per key; tombstones delete; the active segment is never compacted | instruments churn, `segment.ms` | segment listing, read from start | 6 | K.6a |
| G1 | Partitions | A hot key concentrates lag on one partition; a sector partitioner spreads it differently | `skew`, `partitioner` | per-partition rate and lag | 3, 4 | K.6a |
| G2 | Partitions | Adding partitions mid-stream moves keys and breaks per-key order across the change | patch `KafkaTopic.spec.partitions` | auditor reordering | 3, 4 | K.6a |
| G3 | Groups | Classic eager vs cooperative-sticky vs KIP-848 `consumer`: revoked partitions and pause time on scale out/in | `partition.assignment.strategy`, `group.protocol` | rebalance logs, lag gaps | 4 | K.6a |
| G4 | Groups | Consumers beyond the partition count sit idle | sink replicas = 7 | assignment | 4 | K.6a |
| G5 | Groups | A static member restarted within `session.timeout.ms` causes no rebalance | StatefulSet pod delete | group generation | 4 | K.6a |
| G6 | Groups | **The owner's scenario** (§11.1): two consumers share 100,000 events on 6 partitions. Stopping one moves its partitions to the survivor at once and grows their lag; restarting it rebalances back; uncommitted records are reprocessed. Variants: crash (moves after `session.timeout.ms`), pause (nothing moves), static membership (a crash that returns in time moves nothing) | lab consumers: stop / crash / pause; protocol; assignor; static membership; commit | timeline, live lag, processed ranges | 4 | **K.4** |
| G8 | Groups | A consumer cut off the network keeps processing while its partitions move after `session.timeout.ms`: duplicates, no gaps, and it learns of the loss only when it is back | a network cut (§11.1) | timeline, processed ranges | 4, 8 | K.6a |
| G7 | Partitioning | With `security_id` keys a security stays in one partition, so its `seq` order holds with any number of consumers. With null keys the sticky partitioner spreads it over every partition, and parallel consumers see it out of order | `key_mode`, 1 vs 6 lab consumers | reorder count per key | 3, 4 | K.6a |
| A1 | Admin | Every console action maps to one Admin API call and ACL | console actions | `ex11.lab.audit.v1` | 5 | K.3 |
| A2 | Security | Wrong topic, wrong principal and no token are refused; tokens re-authenticate at `connections.max.reauth.ms` | probes, a short token TTL | errors, OAuth metrics | 11 | K.1/K.6a |
| A3 | Pipelines | Under the same crashes, ClickHouse's Kafka engine (at-least-once) duplicates, `ch-sink` (deterministic batches + `insert_deduplication_token`) doesn't, and the `KafkaConnect` sink is exactly once while records keep coming, but not on a quiet topic; the S3 sink is the baseline | crash each path's consumer mid-batch, with an at-least-once connector as the control; the Kafka engine's part needs `EX11_DISRUPTIVE=1` | auditor vs row counts per table | 8, 9 | K.7b |
| O1 | Operations | A broker stopped for maintenance shrinks every ISR (each survivor reports as many under-replicated partitions as it leads); a restart expands them, but the leadership stays away | cordon + delete a broker (disruptive) | the brokers' own metrics every 1–2 s | 6, 13 | K.6b |
| O2 | Operations | After a restart, leadership is skewed until a preferred-leader election runs; that restores the planned leaders, not an even load: where they put a busy topic on one broker, a Cruise Control `KafkaRebalance` moves leaderships by measured load | `kafka-leader-election`, then `scripts/kafka/cruise-control.sh on` + `KafkaRebalance` (disruptive: the switch rolls the brokers) | leaders and share of the records per broker | 12 | K.6b |
| O3 | Operations | Lag agrees across Kafka Exporter, the Admin API and the auditor's end-to-end latency | — | three sources | 13 | K.6a |
| O4 | Operations (broker failures) | A clean stop hands the leadership over in under a second. A crash stops writes until the controller misses the heartbeats (`broker.session.timeout.ms`, 9 s): at acks=1 on the partitions it led, at acks=all **on every partition**, because it is in every ISR (the others return earlier if the broker restarts and follows again first); consumers stall everywhere too (the high watermark stands still). Producers with retries see latency and lose nothing | SIGTERM, then SIGKILL to the leader (disruptive) | write probe without retries, leader epochs from the brokers' logs, the consumer's timeline | 6, 7 | K.6b |

**Kafka 4.3 vs the book** (each LAB.md entry notes it):
* KRaft only: no ZooKeeper in ch. 6 or 12.
* The KIP-848 consumer protocol (G3): server-side assignment, no stop-the-world. GA in librdkafka since 2.12.
* librdkafka's defaults differ from Java: `enable.idempotence=false`, partitioner `consistent_random`.
* Idempotent producers no longer need the cluster `IdempotentWrite` ACL.
* Chapter 10 (mirroring) is out of scope on one cluster.
* Share groups (KIP-932) are a stretch experiment: librdkafka's share consumer is still a preview.

The book's own ch. 14 example computes stock-market statistics with Kafka Streams. K.5's bars are the Spark
equivalent, and LAB.md points that out.

### 11.1 Levers, evidence and the worked example

**Fault-injection levers** (`experiments/lib.sh`; most are also buttons in the Lab area):

| Lever | How | Shared cluster? |
|---|---|---|
| Stop, crash, pause or slow a consumer | lab consumer controls (§7.5) | no |
| Crash a pod | cut it off the network, then delete it (`ex11_kill_pod`). A forced delete alone is a clean stop: the kubelet still sends SIGTERM and waits 2 s | no |
| Cut a pod off the network | an ephemeral container with `NET_ADMIN` blackholes what the pod sends, except to its gateway (kubelet probes); it lifts itself after 10 minutes (`ex11_cut`, `ex11_uncut`). Not a NetworkPolicy: kindnet checks new connections only | no |
| Publish N events, burst, throttle | generator runs (§3.1); `rate` × 10; `KafkaUser` quotas | no |
| Poison, late, out-of-order or keyless records | generator knobs | no |
| Add partitions, delete records, reset offsets | `KafkaTopic` patch; the console | no (example topics only) |
| Kill the Spark driver or a sink mid-batch | delete the pod; `crash_after` | no |
| Stop a broker | delete its pod: SIGTERM and 30 s, a controlled shutdown; Strimzi starts it again | **yes**: `EX11_DISRUPTIVE=1` |
| Crash a broker | SIGKILL to its JVM from inside the container (the first process is `tini`); the kubelet restarts the container | **yes** |
| Separate a broker from its peers, or from everybody | the network cut above, in the broker's pod and only for the given addresses; lifts itself after 3 minutes | **yes** |
| Keep a broker down | cordon its node and delete the pod; uncordoned on exit, by the watchdog, or by `restore-brokers.sh` | **yes** |
| Switch Cruise Control | `scripts/kafka/cruise-control.sh` (rolls the brokers) | **yes** |

**Evidence, collected by every script.**
* **The spec:** parameters, seed and config hash.
* **The steps:** each action with its timestamp, also written to the timeline as a marker.
* **What Kafka saw:** timeline events, lag per partition every 2 s, processed ranges (§7.5), producer errors and
  retries, and the auditor's report.
* **The results file** is `experiments/results/<id>/<UTC>.md`, with sections Prediction, Parameters, Steps,
  Observations (tables, plus CSV for charts), **Explanation** (blank, yours, with prompts) and Production takeaway.
  LAB.md quotes the runs worth keeping.
* **Found in the build (K.4b).** The scripts drive the lab through the console's API as the admin throwaway user,
  so a script's steps are the Lab's own actions (audited, marked on the timeline) and a run by hand in the Lab area
  is the same experiment. They don't recompute the analysis: the BFF serves it (§5.1), and the scripts add the lag
  samples (the console's group view every 2 s), a sparkline per partition, and a `.json` summary that `verify.sh`
  asserts on. Times from the timeline are the cluster's and the script's steps the workstation's, each counted from
  the consumers' start, because kind's VM clock drifts (K.4a).
* **Found in the verify (K.4b).** The VM clock doesn't just drift, it steps when it resyncs: one run's steps at
  t = 30 s and 60 s landed on the timeline at 43.6 s and 73.6 s (the clock was 14 s behind at the publish and under
  1 s behind at the action). A timeline duration that spans a step is off by up to that much, so K.6 compares
  reassignment times across runs, not against the session timeout to the second. The summary's `reassignment_s`
  counts every partition the action released, including those a crashed member got back once its session expired
  (no move between instances, but the outage). Connections to the Mac's gateway stall now and then: the scripts
  retry a GET, and a PATCH, POST or DELETE only when curl sent no request bytes, so an action is never applied twice.
  A lab consumer's worker outlives stop and start (only a crash replaces it) and builds a new librdkafka client per
  run: glibc's per-thread arenas grew one to 75 Mi of its 96 Mi limit over 15 G6 runs. With `MALLOC_ARENA_MAX=2` it
  levels off at ~26 Mi after the second 100,000-event run (peak 36 Mi).

**As built (K.6a).**
* **Claims are predicates over evidence.** A script stores what it measured as JSON and states each claim as a jq
  predicate over it (`framework.sh`), so the check, the value shown next to it and the results file can't disagree. The
  run fails when a claim doesn't hold. Every change goes on a stack that is undone on exit.
* **The experiments of K.3–K.5 are scripts too** (D5, R2, R4, B4, B5, S1, S3, A1). `verify.sh` keeps its short versions.
* **Levers that were missing:**
  * runs: `skew` (G1); `buffer_kb` with `on_full: block | drop` (B3); the producer's own statistics in the run's state
    (throttle, time in the buffer, records per batch, bytes sent), because librdkafka can't read a topic's size. Runs
    refresh their metadata every 10 s, or they wouldn't see added partitions (G2) for 5 minutes;
  * lab consumer: `max_poll_records` (B7). By default a batch is about a second of work, which can't exceed any
    `max.poll.interval.ms`;
  * bars stream: `starting_timestamp` (R1);
  * lake-sink: `EX11_RAW_PREFIX`, a second sink into `raw/replay/<id>/` that reports no status and leaves the DLQ alone
    (R1, D5);
  * `ex11-lab`: `audit`, `tx-copy`, `compaction`, `reset-group`, `reauth`.
* **Changed from the table.** B1 bursts into a scratch topic instead of the live one, so both rates are known exactly.
  G2 grows a scratch topic: a live topic can't shrink back. G4 uses the 8 lab consumers, not 7 sinks. S4 has its own
  topic with 5 s segments, so the cleaner's work shows within a minute. G5 deletes the pod of a lab consumer.
* **Order across consumers needs a second topic.** No partition's log shows in which order a group processed records.
  G2 and G7 copy them (`commit: transactional`) into a one-partition topic and audit that.
* **D5's negative control replays twice.** An overlap needs a crash between an upload and its commit, a window of
  milliseconds. Two replays of the same stretch show the same thing every time: rotation by record time writes the same
  objects again, rotation by wall clock writes overlapping ones.
* **A transactional run could lose records.** Its resume point counted acknowledged records, including those of the
  transaction that dies with the generator. It now counts committed ones, and commits at least every second.

**Found in the verify (K.6a).**
* **A NetworkPolicy isn't a network fault on kind.** kindnet evaluates new connections only, so a consumer labelled for
  the egress-deny policy `lab-isolated` kept its broker connections, and G8's partitions never moved. The policy is gone. `ex11_cut`
  starts an ephemeral container in the pod's network namespace that sends everything into a blackhole, except to the
  pod's gateway: the kubelet's probes keep passing, or it would restart the container. It doesn't depend on the CNI.
* **A forced delete isn't a crash.** With `--grace-period=0 --force` the API server forgets the pod at once, but the kubelet
  still sends SIGTERM and waits 2 s. The lab consumer committed and left its group, and market-sim finished its step: D4, D5
  and G5 held without testing what they claim. A container's first process can't be killed from inside its own PID
  namespace either, so `ex11_kill_pod` cuts the pod off before it deletes it: whatever the process still does, nobody
  sees it. `verify.sh` uses it for lake-sink and the Spark driver too.
* **Metric labels keep the hyphen.** The brokers replace `.` in topic names, not `-`. The console looked for `_`, so no
  scratch topic had a size or a rate, and B6 passed by skipping its disk check. It only skips now if the live topic has no
  size either.
* **A tolerance can hide the opposite of the claim.** S2 sampled the state after one watermark delay and accepted 40% of
  growth: it "levelled off" while it still grew by every arriving row. `dropDuplicatesWithinWatermark` keeps an event for
  twice the delay (the watermark is one delay behind, and has to pass the event's time plus the delay). S2 waits for that
  now, and compares the growth with what arrived.
* **The bars stream died every 5 minutes, and recovered so well that nobody saw it.** Iceberg renews its Polaris token by
  token exchange unless `token-exchange-enabled` is `false`. Keycloak refuses that for these clients, so the first commit after
  the token's 5 minutes ended the job, and the operator started the next attempt from the checkpoint. No check had
  watched one driver for longer. The console sets the property now; S2 checks that one driver runs the whole stream.
* **The scripts had a race of their own.** The lag sampler and the script wrote their answers to the same file, so now and then
  the script read the sampler's: `verify.sh`'s G6 failed on it once (14 of 60 reads were wrong with a sampler that never
  pauses). Each process has its own file now.
* **Cumulative numbers remember earlier experiments.** The auditor's latency histogram counts since it started. O3 takes
  the difference between two readings; before, a restart of market-sim an hour earlier could fail it.

**As built (K.6b).** `experiments/brokers.sh` holds the faults, the evidence and the way back; `restore-brokers.sh` is the
way back on its own.
* **The way back doesn't depend on the experiment.** The cluster is shared, so:
  * a script starts only with `EX11_DISRUPTIVE=1`, on a healthy cluster with Cruise Control off and no node cordoned;
  * the restore runs first on exit, before topics and consumers are cleaned up (they need Kafka). It uses only
    `kubectl`, because the console needs Kafka too: uncordon, lift the cuts, wait for three brokers with every replica
    in sync, elect the preferred leaders, wait for the `Kafka` CR;
  * a watchdog process does the same if the script is killed, and a network cut lifts itself after 3 minutes;
  * nodes are cordoned with an annotation that says by which run, and only those are uncordoned;
  * every script ends with two checks on the cluster itself: it is whole, and every other tenant's consumer group that
    had members before has them again.
* **What a dead broker takes with it.** The original O4 expected only the partitions it led to stop. With RF 3 on three
  brokers it is in every ISR, so acks=all stops everywhere until the controller fences it, and so do the consumers.
  (Or until it follows again: see "Found in the verify" below.)
* **Two brokers down is two different failures.** Stopped, the second one leaves the ISRs before it goes:
  `NOT_ENOUGH_REPLICAS`. Gone without a word, it stays in them, because the quorum that could remove it went with it:
  timeouts.
* **D1 needs a leader without followers.** Followers fetch within milliseconds, so a plain crash loses acks=1 records
  only by luck. The leader is first cut off from its peers, but not from the producers.
* **One fault, three producers.** D1 runs its three acks settings at the same time against the same broker: comparable,
  and one crash instead of three.
* **Evidence comes from the brokers.** Prometheus scrapes every 30 s and the console needs Kafka, so the scripts read
  each broker's metrics endpoint and its log: leader epochs, offsets and truncations with exact times. Writes without
  retries (`ex11-lab probe`) show the outage that a normal producer hides.
* **Cruise Control can't see a hot partition.** O2 first used a hot key, 68% of the records on one broker, and got a proposal
  with no moves. Kafka reports bytes per topic and broker, and Cruise Control splits them evenly over the partitions of
  that topic which the broker leads (`SamplingUtils`: `topicMetrics / numLeaders`), so the hot one looks like its cold
  neighbour; and it takes a move only if the target stays within 10% of the average. O2 now creates its topics with
  chosen leaders, 8-2-2 for a busy one and 0-6-6 for an idle one: even counts, uneven load, and pieces small enough to
  move (with 4-1-1 it moved one, because a second would have overloaded its target).
* **librdkafka forgets a failed broker's statistics** once the cluster's metadata no longer lists it, so the run's
  producer adds up its lost connections itself. It doesn't count retried batches at all: the longest wait of a record in
  the producer is the honest number.
* **A run's progress reports no longer wait for their acknowledgement.** The leader of the state topic may be the broker
  that was just stopped, and the run stood still with it.

**Found in the verify (K.6b).**
* **A crashed broker holds up acks=all until it is fenced or until it follows again, whichever comes first.** The kubelet
  restarts the container within a second or two. About 5 s after the crash the new process has read the metadata and
  fetches from the leaders, while the controller still refuses to register it (`DUPLICATE_BROKER_REGISTRATION`: the old
  session lives for up to 9 s). It was never taken out of the ISRs, so its fetches count, and the high watermark moves
  again. The partitions it led itself have no such shortcut: they wait for the election. O4 measures both times.
* **The write probe ended an outage too early.** It took the time at which the next successful write was *sent*. Behind an
  unanswered acks=all request that write waits in line, for longer than its own timeout, so an outage of 5 s looked like
  2.6 s. An outage now ends with an acknowledgement.
* **An experiment must not need Kafka during its own fault.** D1 set a timeline marker while a broker was cut off from its
  followers. A marker writes to the audit topic, which that broker led: 504, and the script stopped (and restored). The
  marker now comes before the fault.
* **O2 measured a load for 20 s**, and the random batches of keyless records put a broker's share within 0.002 of the
  limit. It is a minute now.

**Worked example: G6, stop one of two consumers** (the owner's scenario; built in K.4, so the levers are proven
before K.6):

| # | Step | Mechanism |
|---|---|---|
| 1 | Publish 100,000 simulated market events | a generator run (`count` 100,000, seed 42, `pace` max) into a fresh `ex11.scratch.g6-<UTC>` with 6 partitions |
| 2 | Run two consumers against the partitioned topic | `lab-consumer-0` and `-1` in group `ex11.lab-consumer.g6-<UTC>`, cooperative-sticky, auto-commit 5 s, `processing_delay_ms` 2. Each takes 3 partitions and drains ~500 events/s, so the backlog lasts ~100 s and leaves time to act |
| 3 | Stop one consumer (at t = 30 s) | `stop` on `-1`. Variants: `crash`, `pause`, `crash` with static membership |
| 4 | Observe partition reassignment and consumer lag | the timeline shows `-1` leaving, then `-0` assigned all 6. Lag on the 3 moved partitions stops falling until `-0` picks them up, then everything drains at half the rate |
| 5 | Restart the consumer (at t = 60 s) | `start` on `-1`. Cooperative-sticky moves 3 partitions back; eager would have revoked all 6 first (G3) |
| 6 | Explain what happened and why | the results file computes the time to reassignment, the partitions moved, the lag curves, duplicates and gaps (expected 0). Duplicates are near zero for a stop, because `close()` commits; for a crash they're up to one auto-commit interval, reprocessed by the new owner. It then prompts: why did a stop move partitions within a rebalance round, and a crash only after `session.timeout.ms`? Why did lag grow only on the moved partitions? Where did each duplicate come from, and what would `commit: after` or static membership change? |

The same script takes `--variant` and `--protocol consumer` (KIP-848), so a sweep of runs (stop, crash, pause, static;
classic and consumer) shows each mechanism in isolation.

## 12. Owner decisions (2026-12-20)

1. **Book chapters:** the §11 numbers match the owner's copy.
2. **Simulated speed and universe:**
   * 10× is the default.
   * The owner didn't want 500 securities to strain the shared cluster, so the universe is **configurable, ★ 100**
     (22–1000), next to `speed` (1–60×, live) and `rate` (the actual load knob) (§3.1).
   * §8 shows that the load follows `rate` and that memory, not the universe, is the limit.
3. **Polaris:** Spark's Iceberg access is **limited to the example's namespace** `ex11_markets` (§4.3), not the
   catalog-wide writer role.
4. **New platform ADR 0010** for the data-plane grants, instead of amending ADR 0008.
5. **Cruise Control:** yes, as a **runtime switch, off by default** (P9). The universe size and the speed are
   configurable too (item 2).
6. **Lab area in the console:** every configuration parameter, and start/stop of production and consumption, live
   in a separate part of the React app from the monitoring views (§5.1). Cruise Control shows there read-only.
7. **Approved** with items 1–6.
8. **Refinement, same day:**
   * keep the experiments flexible enough to break the system on purpose, across six themes (partitioning, consumer
     groups, backpressure, delivery guarantees, broker failures, replay). Hence bounded runs (§3.1), lab consumers
     (§7.5), the timeline topic, and §11's principle, mapping, levers and G6 worked example;
   * make sure the chain *simulation → Kafka → consumer application → ClickHouse* is in. Hence `ch-sink` (§7.6),
     as K.7's third path.

## 13. Rejected alternatives

* **Submit Spark through the platform `spark` namespace.** The jobs would run as the platform `spark` identity
  (shared Kafka/Polaris ACLs), labelled objects would land outside the example's namespace, and the BFF would need a
  Role in `spark`.
* **Spark in local mode in a Deployment.** No operator and no opt-in, but it hides executors and shuffle-partitioned
  state, and diverges from the platform's Spark path.
* **OAUTHBEARER for Spark.** The JVM would need the `kind-gateway-ca` in a truststore to fetch tokens from
  `https://iam…`. PLAIN is the verified platform path (AUTH.md §4.9).
* **A RustFS grant in `grants.txt`.** It's additive-only, so teardown couldn't delete the bucket.
* **Console write rights on all `ex11.*` topics with the UI enforcing read-only.** The broker can enforce most of it
  (§4.1), so it does.
* **DLQ re-drive.** Useful, but it's a delivery-semantics feature of its own; a K.6 stretch at most.
* **One image per Rust binary.** Four builds and digests for one example. The services image splits when the
  components are harvested into `services/market-sim` and `apps/kafka-console`.
