# 11-kafka-markets: a Kafka streaming lab

**What it proves (K.1):** a deterministic market-data generator, `market-sim`, produces trades, quotes and reference
data into Kafka **as its own least-privilege identity** from an application namespace the platform admits by name
(platform ADR 0010). Each `security_id` always lands on the partition Java's default partitioner picks, and the
brokers refuse every write outside an identity's ACLs and every client without a valid token. Teardown leaves zero
leftovers: topics, ACLs, Keycloak clients, the RustFS bucket and policies included.

**What it adds (K.2a):** a **Kafka console** at `https://kafka-lab.kind.archistrate.dev`. A Rust backend-for-frontend
serves a React SPA behind oauth2-proxy; a `kafka-viewers` member walks cluster → topic → partition, and anyone
without a Kafka role is refused. The BFF re-checks every API call's access token itself and reads Kafka as its own
least-privilege identity, so the broker, not the UI, keeps the other applications' topics out of view.

**What it adds (K.2b):** the console reads **messages** (by offset, time, key, or a bounded content filter), follows a
**live tail**, and shows **consumer groups** with lag per partition and its history, each topic's **schema** and the
**ACLs**. Reading never moves anyone's offsets: the BFF `assign()`s partitions without joining a group.

**What it adds (K.3a):** **admin actions** for `kafka-admins` members, in context on the Cluster pages: create, alter,
grow, produce to and delete **scratch topics**, **delete records** before an offset, and **reset the offsets** of an
empty group. Every attempt, allowed or refused, lands in the audit topic `ex11.lab.audit.v1`. The broker's ACLs keep
GitOps topics structurally read-only whatever the UI does.

**What it adds (K.3b):** the console's **Lab** area, a form over the control plane: `market-sim`'s spec (what was
asked, on the compacted `ex11.lab.control.v1`) next to its status (what it applied, on `ex11.lab.state.v1`). A
`kafka-admins` member starts and stops production and changes every generator parameter, applies presets and resets to
the Git defaults with a tombstone; viewers see it read-only. The settings survive pod restarts, because every
component, and the BFF, re-reads both compacted topics from the start.

**What it adds (K.4a):** two consumers and the **lake**. `lake-sink` writes trades as Parquet to RustFS
(`s3://ex-11-kafka-markets/raw/<topic>/date=/hour=/<partition>-<first>-<last>.parquet`) and commits an offset only
after its batch is uploaded. Its batches close on an offset count or a record-timestamp window, never on wall-clock
time, so a crash replays and overwrites the same objects: at-least-once delivery, an effectively exactly-once lake.
`market-auditor` reads trades, quotes and bars from the start of the simulated day and counts missing seqs,
duplicates, reordering, poison and broken bars, plus end-to-end latency. Both get a Lab panel (pause is not stop:
the partitions stay, the lag grows), and the console's **Lake** page shows each partition's coverage next to the
sink's committed offsets and previews any Parquet file.

**What it adds (K.4b):** the instruments of the group and delivery experiments. Eight **lab consumers**
(`lab-consumer-0` … `-7`) start stopped; per instance the Lab area starts, pauses, stops, crashes (exit 137, no
LeaveGroup, no commit) and slows them down, with shared settings (topic, group, commit strategy, protocol, assignor,
static membership, timeouts) and per-instance overrides. Each writes its evidence to the timeline: assignments
(assigned, revoked, lost), commits and the processed offset ranges. **Publish N events** starts a deterministic
bounded run of `market-sim` into a scratch topic; the **Timeline** shows every component's events with the Lab's
actions marked and, for a group, the evidence: per partition the moves and their times, the duplicates and the gaps.
A read-only **Brokers** panel shows leaders, ISR and the quorum. [experiments/G6.sh](experiments/G6.sh) runs the
worked example G6 (stop one of two consumers) end to end and writes a results file.

**What it adds (K.5a):** a **Spark Structured Streaming** job, [spark/bars_stream.py](spark/bars_stream.py), shipped as
ConfigMap `ex11-spark-jobs` and run on the platform's Spark image in this namespace (platform ADR 0010). It turns
trades into 1-minute OHLCV + VWAP bars in the Iceberg table `lakehouse.ex11_markets.bars_1m` (Polaris; exactly-once:
Iceberg skips an epoch its snapshots already record), and a second query publishes them to
`ex11.markets.bars.1m.v1`; both keep S3 checkpoints in `s3://ex-11-kafka-markets/checkpoints/`. The Lab's **Spark:
bars stream** panel starts and stops it (the BFF creates and deletes the `SparkApplication`), with
`maxOffsetsPerTrigger`, the trigger, the watermark, the starting offsets and the checkpoint's name as its spec, and
shows the driver's own progress (Spark keeps its Kafka offsets in the checkpoint, so there is no group lag to show).
The **Lake** page lists the table's Iceberg snapshots from Polaris. `deploy.sh` creates the Iceberg namespace and a
Polaris principal per identity (`_lib/polaris.sh`), limited to that namespace; `teardown.sh` removes the tables,
namespace and principals.

**What it adds (K.5b):** the batch half of "batch and stream". A third query of the same application gives every trade
its security's latest quote at or before it and the **effective spread** (Iceberg `trade_spreads`). The Lab's **Spark:
reconcile** panel runs [spark/reconcile.py](spark/reconcile.py) for a simulated date: a batch job recomputes the day's
bars from the raw lake ([spark/bars_batch.py](spark/bars_batch.py), Iceberg `bars_1m_batch`) and compares them with the
stream's. Without late events they are equal. With them the difference is exactly the trades Spark dropped behind the
watermark (`numRowsDroppedByWatermark`), shown bar by bar.

**What it adds (K.7a, optional):** **ClickHouse**, if the platform has granted the example its database there. The same
trades arrive through two paths, one table each: ClickHouse's own **Kafka engine**, and **`ch-sink`**, the example's
consumer on lake-sink's framework. ch-sink names each batch with a deduplication token, so a replay after a crash adds no
row. A materialized view turns the Kafka engine's rows into 1-minute bars as they arrive. The console's **ClickHouse**
page compares the tables with the auditor, offset by offset. Without ClickHouse the rest deploys as before.

**What it adds (K.7b, optional):** a third path without any code of our own: **Kafka Connect** with ClickHouse's sink
connector. Strimzi's operator runs it in this namespace ([manifests/connect](manifests/connect)). The connector keeps its
own offsets in ClickHouse Keeper and claims to deliver exactly once. Experiment **A3** crashes every path with work in
flight and counts: the claim holds while records keep coming, and fails when the topic goes quiet
([DESIGN §7.6](DESIGN.md#76-ch-sink-our-own-consumer-into-clickhouse-rust-k7)).

It is the first step of the Kafka lab of platform plan Phase K. [DESIGN.md](DESIGN.md) holds the whole design: the
console (K.2–K.3b), the lake sink and auditor (K.4a) and lab consumers (K.4b), Spark (K.5a bars, K.5b reconciliation), the
experiments (K.6) and ClickHouse (K.7a; Kafka Connect and experiment A3 in K.7b).

| Layer | Where |
|---|---|
| Kafka OAUTHBEARER (OIDC client credentials) on the `internal` listener; principal = the token's `azp` | platform `infrastructure/AUTH.md` §4.1, §4.7; workloads [ADR 0003](../../docs/adr/0003-kafka-clients-and-event-contracts.md) |
| ACL-only `KafkaUser`s, literal or prefixed on `ex11.` | [prereq/kafka-users.yaml](prereq/kafka-users.yaml) |
| Data-plane grants for the namespace (listener peer, CA reader, Kafka Connect, RustFS, Polaris, Spark, ClickHouse) | platform ADR 0010 |
| ClickHouse tables, views and the Kafka engine (K.7a) | [crates/ch-sink/sql/schema.sql](crates/ch-sink/sql/schema.sql) |
| Kafka Connect: the worker, the connector, its tables (K.7b) | [manifests/connect](manifests/connect), [crates/ch-sink/sql/connect.sql](crates/ch-sink/sql/connect.sql), platform `platforms/strimzi-kafka/README.md` |
| Iceberg: one namespace, a Polaris principal per identity (realm role `polaris-ex-11-kafka-markets-*`) | [../_lib/polaris.sh](../_lib/polaris.sh), DESIGN §4.3 |
| Images: native amd64/arm64, `inputs-<hash>` tags, digest pins | workloads [ADR 0002](../../docs/adr/0002-workload-images.md) |

```mermaid
flowchart LR
  subgraph EX[ex-11-kafka-markets, platform-owned]
    SIM[market-sim-0<br/>StatefulSet]
    SINK[lake-sink-0<br/>StatefulSet]
    AUD[market-auditor-0<br/>StatefulSet]
    LCON[lab-consumer-0 … -7<br/>StatefulSet, stopped until started]
    LAB[ex11-lab Jobs<br/>deploy / verify / teardown]
    CA[Secret kafka-cluster-ca<br/>ESO copy]
  end
  subgraph K[kafka: internal listener :9096]
    T[(ex11.markets.trades/quotes/instruments.v1)]
    C[(ex11.lab.control.v1 / state.v1 / events.v1)]
  end
  KC[Keycloak realm platform<br/>7 clients, one per component]
  S3[(RustFS bucket ex-11-kafka-markets)]
  SIM -- OAUTHBEARER --> T
  SIM -- spec in, status + checkpoint out --> C
  T --> SINK -- Parquet, web identity --> S3
  T --> AUD
  T --> LCON
  SINK & AUD & LCON -- spec in, status + timeline out --> C
  LAB -- probes as each identity --> K
  SIM & LAB -. client credentials .-> KC
  LAB -. rc pod, root keys .-> S3
  GW[kgateway<br/>kafka-lab.kind.archistrate.dev] --> OP[oauth2-proxy<br/>kafka-viewer / kafka-admin] --> CON[kafka-console<br/>BFF + SPA]
  CON -- metadata, configs, watermarks --> K
  CON -. sizes, rates, quorum .-> PROM[(Prometheus<br/>platform P8)]
  CON -- lake browser, read-only --> S3
  CON -- /report --> AUD
  PROM -. PodMonitor ex11-lab .-> SINK & AUD & LCON
  CON -- creates / deletes --> SPK[SparkApplication ex11-bars-stream<br/>driver + executor, K.5a]
  T -- OAuth-over-PLAIN --> SPK -- bars_1m, vended credentials --> ICE[(Iceberg lakehouse.ex11_markets<br/>Polaris)]
  SPK -- bars --> BARS[(ex11.markets.bars.1m.v1)]
  SPK -- checkpoints, web identity --> S3
  CON -- driver progress :8090 --> SPK
  CON -- one run per request --> REC[SparkApplication ex11-reconcile-…<br/>batch against stream, K.5b]
  S3 -- raw trades, the stream's ledger --> REC -- report --> S3
  ICE -- bars_1m --> REC -- bars_1m_batch --> ICE
  CON -- table metadata, reader principal --> ICE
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

## The console (K.2a, K.2b, K.3a, K.3b, K.4a, K.4b)

**Cluster** area, for every signed-in user:
* **Cluster:** id, Kafka and Strimzi versions, the **active controller** (the KRaft quorum leader), brokers with
  leader and partition counts, and each node's view of the metadata quorum (state, leader, epoch, high watermark,
  log end). Under KRaft, a metadata response names a random broker as "controller"; the page shows both.
* **Topics:** the `ex11.*` topics the BFF's identity may describe, with partitions, RF, `min.insync.replicas`, health,
  retention, records and size. A **GitOps** badge marks topics owned by a `KafkaTopic` (structure changes go to Git).
* **Topic → partition:** leader, replicas, ISR, log start/end offsets, records/s and size per replica; the topic's
  non-default configs and its `KafkaTopic`; a broker's configs.
* **Messages** (from a topic or partition): the newest records, or from an offset or a time (`offsetsForTimes`),
  by **key**, or through a **filter** (a substring, or `/json/pointer=value`). Kafka has no key or content index: a
  key is hashed with murmur2 (as Java producers do) to its one partition, and a filter scans at most 10,000 records
  within 10 s; the page says how much it read. Each record shows its decoded JSON, headers (CloudEvents), timestamp
  type, and whether it matches the schema its `ce_dataschema` header names. `read_committed` by default.
* **Live tail:** Server-Sent Events from `/api/tail/<topic>`. The server buffers at most 1,000 records per tail and
  drops (and counts) the oldest when the browser falls behind; 3 tails per user, 15 minutes each.
* **Groups:** every `ex11.*` group with its protocol (**classic** or **consumer**, KIP-848), state, members,
  assignor and coordinator; a group's page has the live lag per partition (log end − committed offset), each
  partition's owner, the target assignment while a consumer-protocol member reconciles, and 30 minutes of lag
  history from Kafka Exporter.
* **Schema** and **ACLs:** a topic's JSON Schema from Git (the text the components validate with), and the
  `KafkaUser` rules that match a topic or group; the ACLs page lists every rule on `ex11.*` and the super users.

**Admin actions** (`kafka-admin` only; hidden from viewers, and the BFF refuses them too):
* **Scratch topics** (`ex11.scratch.*`, Topics page and the topic's page): create (RF 3, ≤ 12 partitions, 4 MiB
  segments, zstd), alter `cleanup.policy` (`delete` or `compact,delete`), `retention.ms`, `retention.bytes`
  (1–32 MiB per partition) and `min.insync.replicas`, add partitions (the page warns that keys move: murmur2(key) mod
  the new count), produce a message, delete the topic. Together the scratch topics may hold at most 64 MiB per broker
  (Σ partitions × `retention.bytes`; `CONSOLE_SCRATCH_BUDGET_MIB`, up to 256). Kafka's AlterConfigs replaces all of a
  topic's overrides, so the BFF merges the change into the current ones.
* **Delete records** before an offset (DeleteRecords, the topic's page): on any `ex11.*` topic but the audit topic.
  The log start offset moves; a consumer behind it gets `OFFSET_OUT_OF_RANGE` and falls back to
  `auto.offset.reset`. Compacted topics refuse it (`POLICY_VIOLATION`).
* **Reset offsets** (the group's page): earliest, latest, a time or an offset, for one partition or all, previewed
  first. Only for an **empty** group: a member would overwrite the offsets at its next commit, so the BFF refuses
  (409) and names the members.
* Destructive actions need the topic or group name typed as a confirmation; the BFF checks it too.
* Each attempt writes one `audit.v1` record (who, roles, action, target, parameters, before/after, `ok`, `error` or
  `denied`) to `ex11.lab.audit.v1`; **Audit** in the header browses it. The console never deletes from that topic.
* Changes need the header `X-Requested-By: kafka-console`, which the SPA sends: a cross-site page can't, so the
  oauth2-proxy session cookie alone can't change anything (CSRF).
* **Quotas** (ACLs page): each `KafkaUser`'s client quotas, read-only (none are set yet).

Three layers refuse what the lab doesn't allow: the broker (the BFF's ACLs grant Create, Alter, AlterConfigs and Write
only on `ex11.scratch.`), the BFF's policy (the scratch caps, no structural change to a topic a `KafkaTopic` owns,
the append-only audit topic, empty groups only), and the role.

**Lab** area (DESIGN §5.1, §6; every signed-in user sees it, `kafka-admin` changes it):
* **Status strip:** each component instance's phase, events/s, the spec's `generation` against the
  `observed_generation` it reports (a **pending** badge until they match, and for changes it holds back, such as the
  universe), and its last heartbeat.
* **Producer: market-sim:** a form built from `control.v1.json` (the schema the BFF and `market-sim` enforce): each
  field shows the spec (an **override** or the Git default; ↺ removes the override), the value the instance
  applied, the Git default, and when a change applies: live (`running`, `speed`, `rate`, skew, late, out-of-order and
  poison percentages…), at the **next simulated day** (`universe`, `seed`), or with a **new producer session**
  (`delivery`, `acks`, `linger_ms`). **Start / Stop production** flips `running`.
* **Presets:** `default` (universe, speed and rate back to the Git defaults), `small-fast` (22 instruments at 60×),
  `burst` (10× the default rate). **Reset** writes a **tombstone** on the component's key, so compaction keeps only it
  and every field is the Git default; its generation rides in the `ex11_generation` header.
* **Consumer: lake-sink** (K.4a): **Pause / Resume** flips `running` (`pause()` on every partition: the sink stays in
  its group, no rebalance, and its lag grows). `max_records` and `rotate_s` (the batch boundaries) apply at the
  next batch and need the typed confirmation: a replay across the change would cut other batches. `upload_delay_ms`
  and `upload_queue` apply live (a full queue pauses the partitions: backpressure); `quotes`, `group_protocol`
  and `assignor` rebuild the consumer (a rebalance). Presets `default`, `fast-batches` (30 s), `slow-sink` (B4).
  The panel lists each partition's position, committed offset, high watermark, lag and open batch.
* **Consumer: ch-sink** (K.7a, with ClickHouse): the same panel. **slow-database** (5 s per INSERT) shows backpressure.
* **Consumer: market-auditor** (K.4a): **Pause / Resume**, and **Reset the view to the start of the simulated day**
  (writes `reset_view`). The panel shows its report: records, keys, missing, duplicates, reordered, baselines,
  poison, broken bars and latency per topic, and the last anomalies.
* **Publish N events** (K.4b): a bounded run of `market-sim` (key `market-sim/run/<id>`): exactly `count` trades of
  the market of (`seed`, `universe`), the same events every time, into a topic, optionally a new scratch topic
  (partitions, `retention.bytes`) created first; `pace` `max` or events/s, `key_mode`, the delivery settings. The
  runs' progress (delivered of count) comes back on the state topic; **Cancel** writes a tombstone. Audited as
  `lab-run` and `lab-run-cancel`.
* **Lab consumers** (K.4b, DESIGN §7.5): the 8 instances, each with its phase, desired state, group and topic,
  partitions and lag, rate, totals and generation. Per instance: **Start**, **Pause** (keeps its partitions, lag
  grows), **Stop** (commits and leaves: the partitions move at once; a static member doesn't leave), **Crash** (exit
  137 without leaving or committing: the partitions move after `session.timeout.ms`), **slow** (a processing delay per
  record), **crash after** N records (mid-batch), and ↺ (back to the shared settings). The shared settings
  (key `lab-consumer`) are a form like the producer's: `topic` (`ex11.markets.*`, `ex11.scratch.*`), `group`
  (`ex11.lab-consumer.<name>`), `processing_delay_ms`, `commit` (`auto` every `auto_commit_ms`, `before`, `after`,
  `transactional` into `<topic>.out`), `group_protocol`, `assignor`, `static_membership`, `session_timeout_ms`,
  `max_poll_interval_ms`, `crash_after`; group settings rebuild the consumer (a rebalance). Presets `default` and
  `g6`. One generation sequence covers the shared key and the instances' keys `lab-consumer/<n>`; changes are audited
  as `lab-update`/`lab-reset` on `lab/lab-consumer[/<n>]`. A walkthrough of G6 by hand sits in the panel.
* **Timeline** (K.4b): `ex11.lab.events.v1`, newest first, filtered by group and instance (the console keeps the last
  20,000 events), with the Lab's actions (`lab-action`) and markers highlighted. For a group, the **evidence**
  (DESIGN §7.5): per partition its owners, each move (who released it, how, and how many seconds until the next
  assignment), the records processed by each instance, the offsets processed twice (and by whom) and the offsets
  never processed (gaps).
* **Brokers (read-only)** (K.4b): per broker the quorum state, leaders and under-replicated partitions (all topics,
  Prometheus) and the example's leaders, replicas and ISR memberships, with any under-replicated or offline `ex11`
  partition. Stopping a broker stays an experiment-script action (`EX11_DISRUPTIVE=1`, K.6b).
* **Spark: bars stream** (K.5a, DESIGN §7.3): **Start** creates the `SparkApplication` `ex11-bars-stream` from the
  spec (1 driver + 1 executor, 1g each, about 2.8 GiB together; `restartPolicy: Always`), **Restart now** and
  **Stop** delete it first (typed confirmation). The spec (key `spark-bars`) applies at the next start:
  `max_offsets_per_trigger` (★ 20,000; B5), `trigger_s` (★ 10), `watermark_s` (★ 120 simulated seconds; S1),
  `starting_offsets` (★ `earliest`, used only without a checkpoint) and `checkpoint` (★ `main`: the directory under
  `checkpoints/<query>/`; a new name starts without one, R2, so it needs the typed confirmation). The panel shows the
  operator's state, the driver and, per query, the driver's progress since it started: batches, input rows, the
  largest batch, rows dropped by the watermark, the watermark and the state size. **Check the Iceberg table** counts
  bars, duplicate (security, minute) keys and minutes without a bar per simulated date on the running application,
  next to the latest snapshots' streaming query id and epoch. Audited as `lab-spark-start`, `lab-spark-restart`,
  `lab-spark-stop`. K.5b adds `spread` (★ on: the spread query) and `quote_lookback_s` (★ 120 simulated seconds, the
  oldest quote a trade is compared with); **Check the spreads** counts the trades with and without a quote, and
  compares their number with the trades in the bars.
* **Spark: reconcile** (K.5b, DESIGN §7.4): pick a simulated date the lake has and a checkpoint of the bars stream, and
  **Reconcile**. One run is one `SparkApplication` (`ex11-reconcile-<UTC time>`) that ends after a minute or two; its
  report stays in the bucket (`reports/reconcile/`), and the operator drops the application after an hour. The result
  is `equal`, `explained` (late trades, and nothing else), `unexplained`, or nothing to compare yet, with the numbers
  behind it and sample bars side by side. **One Spark application runs at a time** (`CONSOLE_SPARK_MAX_CONCURRENT`,
  memory): stop the bars stream first; a run can be cancelled. Audited as `lab-spark-reconcile` and
  `lab-spark-reconcile-cancel`. To see S1: start the stream, set market-sim's `late_pct` to 10 and `late_max_s` to 600
  for a minute, set them back, wait a minute, stop the stream, reconcile the date. The lake follows its open batches
  (★ up to 5 min of record time), so a run right after the stop compares up to where the lake ends and says so.
* **Platform (read-only):** Cruise Control (switched by a platform script, P9, because it rolls the shared brokers),
  Kafka Exporter, the metrics reporter, and whether Prometheus scrapes the lab's consumers (PodMonitor `ex11-lab`).
* Changes that disrupt the data (`universe`, `seed`, `delivery`, `partitioner`, `key_mode`, and a preset or reset
  that changes them) need the component's name typed as a confirmation. The BFF resolves each change with
  `market-sim`'s own rules (`acks` 0/1 only without idempotence), writes the next `generation`, and audits it as
  `lab-update`, `lab-preset` or `lab-reset` on target `lab/market-sim`.

**ClickHouse** page (K.7a, only with the tier; read as the SQL user `ex11_markets_console`, which may only `SELECT`):
* **Per replica:** the rows of each path's table and the age of its newest record, and how long a record takes from Kafka
  to the table (p50, p99 over 5 minutes).
* **Newest bars:** the current simulated minute from `bars_1m`, which a materialized view keeps up to date.
* **Against the auditor:** per partition the expected and actual rows, duplicates and missing ones, for the offsets both
  have seen. `equal`; `different` (a finding); `waiting` (the path hasn't committed that far yet); or `expired` (the
  auditor's view is older than the table's one day: reset it in the Lab).
* **Kafka Connect** (K.7b): the state of the connector and its task, with the first line of a failure. The operator
  refreshes it every 2 minutes. What the sink couldn't use or gave up on is in topic `ex11.connect.dlq`. This path can't
  check a record, so well-formed JSON that is no trade becomes a row; those are counted apart.

**Lake** page (K.4a, every signed-in user; read with the console's own read-only web identity, RustFS policy
`kafka-console *:ro`):
* **Coverage** of trades (or quotes) per partition: batches, objects, size, the offsets the lake covers, the group
  `ex11.lake-sink`'s committed offset, the log's watermarks, and three things a correct lake never has: gaps,
  overlapping batches, and offsets committed but in no object (loss). The open batch (committed → log end) isn't in
  the lake yet: it closes at the first record of the next window.
* **Objects:** the bucket by prefix (`raw/<topic>/date=…/hour=…/`), and a **Parquet preview** of any object: rows, row
  groups, compression, the columns with their logical types (`price` is `DECIMAL(18,4)`), the key-value metadata
  naming the batch's topic, partition and offsets, and the first 20 rows.

* **Iceberg (Polaris)** (K.5a): the tables of `lakehouse.ex11_markets`, read from Polaris as the console's own
  principal `service-account-ex-11-kafka-markets-console-bff` (a reader on that namespace only): location, identity
  partition on `sim_date`, columns, and the last 20 snapshots with their added and total rows and the streaming query
  id and epoch that make the sink exactly-once.

The same objects show in the RustFS console (`https://rustfs.kind.archistrate.dev`, bucket `ex-11-kafka-markets`)
for members of `rustfs-viewers`/`rustfs-admins`.

Kafka has no API for replica sizes or the quorum that librdkafka speaks, so those come from Prometheus (platform P8:
Strimzi Metrics Reporter + Kafka Exporter). Its series carry the topic as `ex11_markets_trades_v1`: the reporter
sanitizes `.` to `_`, which is why Kafka warns against topic names that differ only in those two characters.

Sign in as a throwaway user (`deploy.sh` creates them; passwords in Secret `console-users`):

```bash
kubectl -n ex-11-kafka-markets get secret console-users -o jsonpath='{.data.viewer}' | base64 -d; echo
# then open https://kafka-lab.kind.archistrate.dev as ex-11-kafka-markets-viewer
```

`ex-11-kafka-markets-admin` (`kafka-admins`) also gets the admin actions and changes the Lab; `ex-11-kafka-markets-nobody` gets 403 from
oauth2-proxy. Members of the platform groups `kafka-viewers`/`kafka-admins` (for example `platform-admin`) can sign in
too. The UI builds with `cd console && npm ci && npm run build`; `npm run dev` proxies `/api` to a BFF on
`localhost:8080`.

## Run it

Prerequisites: the platform with platform ADR 0010's grants for this namespace (Kafka, Spark, RustFS, Polaris tiers),
`kubectl`, `jq`, `yq`, `git`, and the platform clone next to this one.

```bash
export ARGOCD_WORKLOADS_REPO_TOKEN=...      # while this repo is private
EX11_UNIVERSE=100 EX11_SPEED=10 examples/11-kafka-markets/deploy.sh   # overrides are optional
examples/11-kafka-markets/verify.sh
examples/11-kafka-markets/teardown.sh
```

`deploy.sh` generates the nine Kafka identities' secrets (in `keycloak` and here), applies `prereq/` (Argo CD's Role,
the `KafkaTopic`s, `KafkaUser`s and `KeycloakOIDCClient`s), creates the Iceberg namespace `lakehouse.ex11_markets`
with its Polaris roles and principals (and the realm roles that map to them), the RustFS bucket and per-ServiceAccount policies,
writes the first control record (`EX11_UNIVERSE`, `EX11_SPEED`, `EX11_RATE`, `EX11_SEED`), then lets Argo CD sync
`manifests/`. For the console it also generates the sign-in client's and oauth2-proxy's cookie secrets, applies the
console's read Role in `kafka`, and creates the three throwaway users. Re-running it resets `market-sim`'s spec to the Git defaults plus those overrides.

**ClickHouse** is detected: with the platform's grant (Secret `clickhouse/clickhouse-user-ex11-markets`), `deploy.sh`
copies the credentials, creates the tables and adds the Component [manifests/clickhouse](manifests/clickhouse) to the
Application. `EX11_CLICKHOUSE=0` deploys without it, `EX11_CLICKHOUSE=1` fails if it is missing. The tables are created
only if they don't exist: after a change of `schema.sql`, tear down first.

**Kafka Connect** is detected too, when ClickHouse is on: it needs the connector's ClickHouse user and Strimzi's operator
watching this namespace (platform step P10). `EX11_CONNECT=0` deploys without it, which saves a JVM of about 0.7 GiB;
`EX11_CONNECT=1` fails if the platform hasn't granted it. To change the connector, edit
[connector-trades.yaml](manifests/connect/connector-trades.yaml) and let Argo CD sync: the operator reverts what you change
through Connect's REST API.

Change the spec without the console (the Lab area does the same), as the console's identity:

```bash
source examples/11-kafka-markets/lib.sh
lab console-bff control --spec '{"running": true, "rate": 400, "speed": 20}'
lab console-bff control --key market-sim/run/demo --spec '{"count": 100000, "target": "ex11.scratch.demo", "pace": "max"}'
lab console-bff control --delete   # a tombstone: back to the Git defaults
lab console-bff control --component lab-consumer --key lab-consumer/0 --spec '{"state": "running"}'
lab lab evidence --group ex11.lab-consumer.demo --topic ex11.markets.trades.v1   # the timeline's analysis, as JSON
lab console-bff control --component spark-bars --spec '{"max_offsets_per_trigger": 500}'   # applies at the next start
```

The Spark jobs' pipelines run locally (no Kafka, no Polaris: text files in, a Hadoop Iceberg catalog out) in the
platform image. The second test runs the bars query with late trades and reconciles it, so the watermarks and the
numbers of dropped rows are Spark's own:

```bash
docker run --rm -v "$PWD/examples/11-kafka-markets/spark:/jobs:ro" \
  ghcr.io/archistrate/images/spark:4.0.4-1 /opt/spark/bin/spark-submit /jobs/test_bars_stream.py
docker run --rm -v "$PWD/examples/11-kafka-markets/spark:/jobs:ro" \
  ghcr.io/archistrate/images/spark:4.0.4-1 /opt/spark/bin/spark-submit /jobs/test_reconcile.py
```

## Experiments

**[LAB.md](LAB.md) is the lab guide:** the questions by theme, how to run them and what to do with the results.

Each script makes a prediction, drives the lab through the console's API as the admin throwaway user (the same calls
as the Lab area, so each step is audited and marked on the timeline), collects its own evidence and writes
`experiments/results/<id>/<UTC>.md` (Prediction, Parameters, Steps, Observations, a blank Explanation with prompts,
Production takeaway), the lag samples as `.csv` and the evidence as `.json` (DESIGN §11.1). The levers are in
[experiments/lib.sh](experiments/lib.sh), what the K.6 scripts share in
[experiments/framework.sh](experiments/framework.sh), the broker faults and the way back in
[experiments/brokers.sh](experiments/brokers.sh). Results are not committed; LAB.md quotes the runs worth keeping.

```bash
examples/11-kafka-markets/experiments/run-all.sh groups     # a theme: groups delivery replay backpressure state admin
examples/11-kafka-markets/experiments/run-all.sh B2 S4      # or single experiments
examples/11-kafka-markets/experiments/run-all.sh pipelines  # A3: needs ClickHouse and Kafka Connect
examples/11-kafka-markets/experiments/D6.sh --help
```

They need what `verify.sh` needs, plus the right to patch the example's `KafkaUser` (B2, B3) and Keycloak's admin
(A2). Everything they change is restored when they exit.

**D1, D2, O1, O2 and O4 stop brokers of the shared Kafka cluster** (K.6b, DESIGN §8). They refuse to run without
`EX11_DISRUPTIVE=1`, are never part of a plain `run-all.sh`, and need cluster-admin rights: they delete broker pods,
cordon nodes, exec into brokers and (O2) switch Cruise Control with the platform's `scripts/kafka/cruise-control.sh`.

```bash
EX11_DISRUPTIVE=1 examples/11-kafka-markets/experiments/run-all.sh brokers    # ends with a check of the cluster
examples/11-kafka-markets/experiments/restore-brokers.sh --check              # that check at any time; without --check it repairs
```

**A3 crashes the ingestion paths** (K.7b). Its default run stays inside the example. With `EX11_DISRUPTIVE=1` it also cuts
one shared ClickHouse server off from the brokers for a minute, which stops every application's Kafka tables on that
server; ClickHouse itself isn't restarted. At the end it removes the rows it made appear twice.

**G6, stop one of two consumers** (DESIGN §11.1): 100,000 events into a fresh 6-partition scratch topic,
`lab-consumer-0` and `-1` in a fresh group (cooperative-sticky, auto-commit 5 s, 2 ms per record), the variant on
`-1` at t = 30 s, `-1` started again at t = 60 s, then the reassignments, the lag per partition (every 2 s, with a
sparkline per partition), the duplicates and the gaps. It exits non-zero on a gap or duplicates beyond the
variant's bound (about 0 for a stop or a pause, one auto-commit interval for a crash).

```bash
examples/11-kafka-markets/experiments/G6.sh                       # --variant stop
examples/11-kafka-markets/experiments/G6.sh --variant crash       # moves only after session.timeout.ms (45 s)
examples/11-kafka-markets/experiments/G6.sh --variant pause       # no move: the lag of -1's partitions stays
examples/11-kafka-markets/experiments/G6.sh --variant static      # a static member returns in time: no move
examples/11-kafka-markets/experiments/G6.sh --variant static --protocol consumer   # KIP-848
```

A run takes 2–4 minutes; afterwards it resets both instances' overrides and deletes its topic (`--keep` keeps them).
Its group stays until `teardown.sh` (or verify's cleanup). The same run by hand: the walkthrough in the Lab
consumers panel.

### Expected `verify.sh` output

```text
==> Positive checks
  ok   Application ex-11-kafka-markets is Synced/Healthy in project examples
  ok   StatefulSets, Deployments, HTTPRoute, ServiceAccount, ExternalSecret, NetworkPolicy, PodMonitor and the Spark jobs ConfigMap are tracked by ex-11-kafka-markets
  ok   market-sim-0 is ready
  ok   lake-sink-0 and market-auditor-0 are ready
  ok   the 8 lab consumers (lab-consumer-0 … -7) are ready
  ok   kafka-console and its oauth2-proxy are ready
  ok   the Strimzi cluster CA was copied into ex-11-kafka-markets by ESO
  ok   10 KafkaTopics are Ready
  ok   8 KafkaUsers are Ready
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
==> Console (K.2): https://kafka-lab.kind.archistrate.dev through oauth2-proxy, as the throwaway users
  ok   the viewer (ex-11-kafka-markets-viewer) signs in through oauth2-proxy
  ok   the console's SPA is served to the viewer
  ok   the BFF sees the viewer as kafka-viewer, not admin
  ok   viewer: cluster (id, 3 brokers, controller, Kafka version)
  ok   viewer: KRaft quorum of 3 nodes, one leader = the active controller (Prometheus, platform P8)
  ok   viewer: topics are ex11.* only; ex11.markets.trades.v1 has 6 partitions, RF 3, a GitOps owner and records
  ok   viewer: ex11.markets.trades.v1 partitions (leaders, ISR 3, log end > 0), its KafkaTopic and min.insync.replicas=2
  ok   viewer: ex11.markets.trades.v1 partition sizes and rates from Prometheus
  ok   viewer: partition ex11.markets.trades.v1/0 has 3 in-sync replicas and one leader
==> Console (K.2b): messages, live tail, consumer groups, schemas, ACLs
  ok   viewer: messages of ex11.markets.trades.v1/0 from an offset (20 in order, decoded JSON valid against trade.v1, CloudEvents headers)
  ok   viewer: the newest 30 messages of ex11.markets.trades.v1 across its 6 partitions
  ok   viewer: messages of ex11.markets.trades.v1 since a timestamp (ListOffsets by time)
  ok   viewer: messages by key read only the key's murmur2 partition (= the partition it was found on)
  ok   viewer: the content filter /security_id=<key> returns only that security, within the 10k scan bound
  ok   viewer: a live tail streams start, records and end events (SSE through kgateway and oauth2-proxy)
  ok   the tails moved no offsets: the console's reader group ex11.console.reader doesn't exist (404)
  ok   viewer: a 4th live tail while 3 are open is refused (429)
  ok   groups ex11.lab.verify.classic and ex11.lab.verify.consumer are Stable with one member each
  ok   viewer: ex11.lab.verify.classic (classic) has lag on each of the 6 partitions of ex11.markets.trades.v1, all assigned
  ok   viewer: ex11.lab.verify.consumer (consumer, KIP-848) has lag on each of the 6 partitions of ex11.markets.trades.v1, all assigned
  ok   viewer: ex11.lab.verify.classic's lag history from Kafka Exporter (Prometheus), per partition
  ok   viewer: ex11.markets.trades.v1's schema is trade.v1, served from Git
  ok   viewer: ACLs: market-sim writes and the auditor reads ex11.markets.trades.v1; the 5 ex11 KafkaUsers are listed
  ok   the admin (ex-11-kafka-markets-admin) signs in and is kafka-admin
==> Console (K.3a): admin actions on a scratch topic and a group, each in ex11.lab.audit.v1
  ok   admin: creates scratch topic ex11.scratch.verify.k3a-<run> (3 partitions, retention.bytes 4 MiB, 4 MiB segments)
  ok   admin: alters its retention.ms and min.insync.replicas; the other overrides stay
  ok   admin: adds a partition (3 -> 4), with the key -> partition warning
  ok   admin: produces 20 records to ex11.scratch.verify.k3a-<run>/0
  ok   admin: deletes the records of ex11.scratch.verify.k3a-<run>/0 before offset 6: the log start offset moves 0 -> 6
  ok   group ex11.lab.verify.reset-<run> (an ex11-lab reader of ex11.scratch.verify.k3a-<run>) is Stable
  ok   admin: resetting a group with members is refused (409)
  ok   the reader left: ex11.lab.verify.reset-<run> is Empty, with ex11.scratch.verify.k3a-<run>/0 committed at 20
  ok   admin: resets the empty group to earliest (preview, then commit): ex11.scratch.verify.k3a-<run>/0 committed 20 -> 6, lag 14
==> Console negative checks (K.3a): the BFF refuses viewers, cross-site requests and changes outside the scratch rules
  ok   viewer: creating a scratch topic is refused (403)
  ok   viewer: deleting records is refused (403)
  ok   admin: a change without the X-Requested-By header is refused (403, CSRF)
  ok   admin: altering GitOps topic ex11.markets.trades.v1 is refused (403: not a scratch topic)
  ok   admin: a scratch topic over the budget (12 x 32 MiB) is refused (403)
  ok   admin: deleting records from the audit trail is refused (403)
  ok   admin: deletes ex11.scratch.verify.k3a-<run> (a wrong typed confirmation is refused first, 400)
  ok   every action of this run is in ex11.lab.audit.v1: 7 kinds ok, the refusals denied or error, valid audit.v1 with CloudEvents headers
==> Console (K.3b): the Lab area, over ex11.lab.control.v1 and ex11.lab.state.v1
  ok   viewer: the Lab shows market-sim's spec next to its status (market-sim-0 running, in sync) and the platform switches
  ok   viewer: changing the Lab is refused (403)
  ok   admin: a spec outside control.v1.json is refused (rate 5000: 400)
  ok   admin: acks=1 without a delivery mode that allows it is refused (400)
  ok   admin: stops production: market-sim reports stopped, and ex11.markets.trades.v1 doesn't grow for 10 s
  ok   admin: starts it with rate 400 and speed 20 in one change, applied live; ex11.markets.trades.v1 grows again
  ok   admin: universe 150 needs the typed confirmation, then is pending until the next simulated day
  ok   the settings survive restarts of market-sim and of the BFF (same generation, rate, speed, pending universe)
  ok   admin: preset burst applies live (rate 2000); small-fast without the confirmation is refused (400)
  ok   admin: reset to the Git defaults (a tombstone; refused without the confirmation first): nothing pending
  ok   admin: the deploy's spec is restored
  ok   every Lab change of this run is in ex11.lab.audit.v1 (lab-update, lab-preset, lab-reset ok; the refusals denied or error)
==> Console (K.4a): lake-sink, market-auditor and the lake
  ok   viewer: the Lab shows lake-sink (group ex11.lake-sink, 6 partitions) and the auditor (assign, 15 partitions) running, in sync
  ok   Prometheus scrapes lake-sink-0, market-auditor-0 and the lab consumers (PodMonitor ex11-lab)
  ok   viewer: pausing lake-sink is refused (403)
  ok   admin: lake-sink's rotate_s needs the typed confirmation (400), then a batch per 20 s of record time
  ok   market-sim produces (a simulated day, not the night)
  ok   Parquet lands for every partition of ex11.markets.trades.v1; the console's coverage has no gaps, overlaps or committed offsets outside the lake
  ok   the objects are in RustFS (rc ls with the root keys)
  ok   viewer: a Parquet preview (DECIMAL(18,4) prices, the batch's offsets in the metadata, rows inside the batch)
  ok   viewer: the preview of a missing object is not found (404)
  ok   market-sim produces (a simulated day, not the night)
  ok   lake-sink killed mid-batch (kill -9) replays from its committed offsets: no gap, no overlapping object, nothing committed outside the lake
  ok   the auditor is clean: no missing seq, no duplicates, no broken bars on ex11.markets.trades.v1 and ex11.markets.quotes.v1
  ok   market-sim produces (a simulated day, not the night)
  ok   admin: pausing lake-sink keeps its partitions (one member, commits frozen) and its group lag grows
  ok   admin: resuming lake-sink drains the lag (every partition commits past its log end at the resume)
  ok   admin: pausing the auditor stops its counts
  ok   admin: resuming the auditor audits again
  ok   admin: an auditor view reset rebuilds from the start of the simulated day, still clean
  ok   admin: lake-sink and the auditor reset to the Git defaults (the sink's needs the confirmation)
  ok   every Lab change of lake-sink and the auditor is in ex11.lab.audit.v1 (ok, denied, error)
==> ClickHouse (K.7a, K.7b): two ingestion paths, or three with Kafka Connect, one table each
  ok   ch-sink-0 is ready and tracked by ex-11-kafka-markets
  ok   the 12 tables and views exist in ClickHouse database ex11_markets
  ok   the console's ClickHouse user can't create a table (ACCESS_DENIED)
  ok   viewer: the Kafka engine's group clickhouse.ex11_markets has a member per replica and 6 partitions
  ok   KafkaConnect ex11 and its connector trades are Ready and tracked by ex-11-kafka-markets
  ok   viewer: the connector and its task are RUNNING, exactly once
  ok   Kafka Connect can't write the trades topic (TOPIC_AUTHORIZATION_FAILED)
  ok   viewer: both replicas have every path's rows within 30 s of being produced, and the bars hold
  ok   viewer: each path's table has exactly the auditor's records (no duplicate, nothing missing)
  ok   ch-sink killed with open batches (kill -9): the replay inserts nothing twice
  ok   Kafka Connect killed inside an INSERT (kill -9): the replay inserts nothing twice
  ok   viewer: pausing ch-sink is refused (403)
  ok   admin: pausing ch-sink freezes its table only; the Kafka engine goes on
  ok   admin: ch-sink reset to the Git defaults drains its lag, and every table is equal again
  ok   after all of it the lake is still clean
  ok   after all of it the auditor is still clean
==> Console (K.4b): the lab consumers, runs, the timeline and G6
  ok   viewer: the Lab shows 8 lab consumers, each stopped and in sync
  ok   the BFF refuses a viewer, instance 8, a group outside ex11.lab-consumer. and a run into a missing topic
  ok   G6 (stop, 20,000 events): -1's 3 partitions move to -0 and back, about 0 duplicates, no gap
  ok   G6 (a static member crashes and returns within the session timeout): no move, duplicates within one auto-commit interval, no gap
  ok   viewer: the group's timeline (joined, assigned, processed, crashed) with the Lab's actions marked
  ok   viewer: the group's evidence: 20,000 offsets on 6 partitions, no gap
  ok   viewer: the brokers panel: 3 brokers, every ex11 partition led and fully replicated
  ok   viewer: the 8 lab consumers are stopped again
  ok   every lab-consumer and run change is in ex11.lab.audit.v1 (ok, denied, error)
==> Console (K.5a): the Spark bars stream (Iceberg, Kafka, checkpoints)
  ok   Polaris: namespace lakehouse.ex11_markets, its 2 roles and principals, and the 2 polaris-* realm roles exist
  ok   viewer: the Lab shows the bars stream stopped, at the Git defaults
  ok   the BFF refuses a viewer's start, a stop without the confirmation or of nothing, and a new checkpoint without the confirmation
  ok   market-sim produces (a simulated day, not the night)
  ok   admin: starts the bars stream (a second start is refused, 409); both queries run
  ok   bars land in Iceberg lakehouse.ex11_markets.bars_1m, no duplicate (security, minute)
  ok   bars land on ex11.markets.bars.1m.v1 and match bar-1m.v1
  ok   viewer: the Lake page reads bars_1m from Polaris (identity(sim_date), snapshots with the streaming query id)
  ok   a killed driver comes back and resumes from its S3 checkpoint: more rows, no duplicates (S3)
  ok   admin: a restart with its checkpoint (typed confirmation) adds rows and no duplicates (R2)
  ok   market-sim produces (a simulated day, not the night)
  ok   admin: a new checkpoint from latest after 60 s down leaves minutes without a bar, no duplicates (R2)
  ok   admin: a new checkpoint from earliest duplicates bars, in micro-batches of at most 500 records (R2, B5)
  ok   admin: the spec back to the Git defaults, then Stop: no SparkApplication, no Spark pod
  ok   every Spark action of this run is in ex11.lab.audit.v1 (ok, denied, error)
==> Console (K.5b): the spread, and batch against stream (S1)
  ok   viewer: the reconcile panel lists the lake's dates and the stream's checkpoints
  ok   the BFF refuses a viewer's run, a bad date, a date without trades and an unknown checkpoint
  ok   admin: lake-sink closes a batch every 20 s of record time (the lake follows the stream)
  ok   market-sim produces (a simulated day, not the night)
  ok   admin: a new checkpoint replays the topics from earliest: bars and spreads catch up
  ok   every trade has its spread row: the latest quote at or before it, within 120 s (over 90% have one)
  ok   a reconcile run is refused while the stream runs (409, spark.max_concurrent)
  ok   admin: the bars stream stops
  ok   a replayed window without late events: the batch job's bars equal the stream's
  ok   market-sim produces (a simulated day, not the night)
  ok   admin: with 10% late events the stream drops trades behind its watermark
  ok   admin: the bars stream stops again
  ok   with late events, batch - stream is exactly Spark's numRowsDroppedByWatermark, every bar explained (S1)
  ok   viewer: Polaris has trade_spreads and bars_1m_batch
  ok   admin: the stream's and the sink's specs back to the Git defaults; no Spark pod
  ok   every reconcile action of this run is in ex11.lab.audit.v1 (ok, denied, error)
==> Console negative checks
  ok   nobody (ex-11-kafka-markets-nobody, no Kafka role) is refused by oauth2-proxy (403)
  ok   viewer: messages of a non-ex11 topic (app-events) are not found (404)
  ok   viewer: a group outside ex11 is not found (404)
  ok   viewer: an offset without a partition is refused (400)
  ok   the BFF refuses a request without a token (401)
  ok   the BFF refuses a malformed token (401)
  ok   the BFF refuses a token issued to another client, ex-11-kafka-markets-console-bff (401)
  ok   the BFF refuses a live tail without a token (401)
  ok   the experiments that stop shared brokers (D1 D2 O1 O2 O4) refuse to run without EX11_DISRUPTIVE=1 (K.6b)
==> The verification groups
  ok   both group readers ran to the end and left their groups
  ok   the verification groups are deleted (as ex-11-kafka-markets-console-bff)
  ok   the G6 groups are deleted (as ex-11-kafka-markets-console-bff)
==> All checks passed.
```

Offsets advance only during a simulated session: right after a session ends, the night gap lasts 5 wall minutes, so
the offsets check waits up to 7 minutes. The K.2b checks add about 2 minutes: two `ex11-lab consume` Jobs hold the
groups `ex11.lab.verify.classic` and `ex11.lab.verify.consumer` for 120 s (verify deletes them at the end), and Kafka
Exporter's lag reaches Prometheus at its scrape interval. The K.3a checks add about a minute: a third reader holds
`ex11.lab.verify.reset-<run>` for 45 s so the reset is first refused, then allowed once the group is empty. `<run>` is
the run's Unix time, so each run's audit records are told apart. The K.3b checks add 1–2 minutes: they restart
`market-sim-0` and the BFF, and end by writing the deploy's spec back. The K.4a checks add 5–20 minutes: the sink's
first batch keeps the 300 s rotation it opened with, the crash and pause checks wait for new batches, and three
checks wait out the night between simulated days (up to 6 minutes) because no batch closes without new records. The
K.4b checks add about 3 minutes: two short G6 runs (20,000 events each), and the cleanup of a static member's group
waits out its 45 s session. The K.5a checks add 15–25 minutes: each start of the Spark application takes 1–3 minutes
(the first one also pulls the Spark image), the driver kill waits out the operator's 15 s restart back-off, and the
`latest` case stays down for 60 s so the gap spans several simulated minutes. The K.5b checks start the application
four more times (two streams, two reconcile runs) and wait 90 s after the late events, so the watermark closes their
minutes and the lake's batches close. The
audit checks read the audit topic from its end offset at the start of their section, not from a workstation
timestamp: kind's Docker VM clock drifts (it was 5 s behind), and reads that lose their connection to the remote
kind host (HTTP 000) are retried.

## Identities

| Component | Keycloak client = KafkaUser | Used for |
|---|---|---|
| market-sim | `ex-11-kafka-markets-market-sim` | the stream; a negative check |
| console BFF | `ex-11-kafka-markets-console-bff` | the console's Kafka reads (metadata, records, tails, groups) and admin actions (scratch topics, delete records, offset resets, the audit trail); the Lab area's control records (and the first one, from `deploy.sh`); teardown's cleanup and proof |
| auditor | `ex-11-kafka-markets-auditor` | `market-auditor` (reads trades, quotes, bars and instruments; reader group `ex11.auditor.reader`); a negative check (read-only identity writing) |
| lake-sink | `ex-11-kafka-markets-lake-sink` | `lake-sink` (group `ex11.lake-sink`, static membership; writes the DLQs); S3 by web identity as ServiceAccount `lake-sink` (RustFS policy `raw/` read-write) |
| lab-consumer | `ex-11-kafka-markets-lab-consumer` | the 8 lab consumers: groups `ex11.lab-consumer.<name>` (control reader `ex11.lab-consumer.reader`), reading `ex11.markets.*` and `ex11.scratch.*`, writing `<topic>.out` (scratch) in transactions `ex11.lab-consumer.<instance>`; reads its own status on the state topic |
| ch-sink | `ex-11-kafka-markets-ch-sink` | `ch-sink` (group `ex11.ch-sink`, static membership; reads trades only). ClickHouse user `ex11_markets_ch_sink`: `INSERT` into `trades_consumer` |
| Kafka Connect | `ex-11-kafka-markets-connect` | the worker (group `ex11.connect`, topics `ex11.connect.*`) and its sink (group `ex11.connect.trades`; reads trades, writes `ex11.connect.dlq`): OAuth-over-PLAIN. ClickHouse user `ex11_markets_connect`: `INSERT` into its tables, `SELECT` and `INSERT` on `connect_state` |
| ex11-lab | `ex-11-kafka-markets-lab` | verification reads; the verification groups `ex11.lab.verify.*` (`ex11-lab consume`) |
| spark | `ex-11-kafka-markets-spark` | the Spark bars stream: OAuth-over-PLAIN (the broker exchanges the client id and secret), reads trades and quotes (`groupIdPrefix` `ex11.spark`, offsets in the checkpoint), writes `ex11.markets.bars.1m.v1`; Polaris principal `service-account-ex-11-kafka-markets-spark` (writer on `lakehouse.ex11_markets`); S3 by web identity as ServiceAccount `spark` (RustFS policy: `checkpoints/` and `reports/` read-write, `raw/` read-only) |

The console's **sign-in** client `ex-11-kafka-markets-console` is separate: oauth2-proxy runs the authorization-code
flow with it, and the BFF accepts only access tokens issued to it (`azp`) that carry `kafka-viewer` or
`kafka-admin`. Its Kafka reads use the `console-bff` identity above, and its ServiceAccount `kafka-console` reads the
Strimzi resources in `kafka` and creates and deletes the `SparkApplication`s of the bars stream and the reconcile runs here
(`prereq/console-rbac.yaml`). The same Keycloak client, with realm role `polaris-ex-11-kafka-markets-reader` mapped
into its tokens, is the BFF's Polaris principal (read-only metadata of `lakehouse.ex11_markets`).

`assign`-only readers (the control and state topics, verification) need `Describe` on a reader group
`ex11.<component>.reader`: librdkafka's `assign()` runs a group handle that looks up the group coordinator. They
never join or commit, so no group is left behind.

## Images

[images.yaml](images.yaml) declares three images and their input paths: `services` (`market-sim`, `ex11-lab`, `lake-sink`, `market-auditor`, `lab-consumer`, `ch-sink`) and
`kafka-console` (the BFF + the built SPA; UI-only changes retag only this one), and `connect` (Strimzi's Kafka image with
ClickHouse's sink connector, [connect.Dockerfile](connect.Dockerfile)). A branch push builds them natively for
amd64 and arm64 (`.github/workflows/images.yml`) under `inputs-<hash>`, reusing the cached dependency layers
(cargo-chef, `npm ci`; ADR 0002 decision 9: about 2 minutes per architecture once warm); then pin them:

```bash
scripts/images/pin.sh examples/11-kafka-markets    # writes the digest into manifests/kustomization.yaml
```

CI (`images` job) fails until the pins match the inputs. Each image carries the notices of what it links or bundles
under `/usr/share/doc/ex11-services/` and `/usr/share/doc/ex11-kafka-console/` (Rust crates, the C libraries, and
the npm packages in the SPA bundle, gated by `console/scripts/licenses.mjs`). The connector's jar bundles 24 libraries:
[connect/java-libraries.tsv](connect/java-libraries.tsv) lists each with its license, and the image build fails if the jar
contains one that isn't listed. Keep the `connect` base image at the Kafka version of the platform's Strimzi.

## kind ↔ EKS

Examples run on kind only. The EKS analogs: the `internal` listener and Keycloak tokens → the same (or MSK IAM);
the Strimzi CA copy by ESO → the same; the RustFS bucket and policies by `rc` with root keys → an S3 bucket and an
IAM role per ServiceAccount (Pod Identity) from tenant grants (Phase 1); the injected STS web identity that lake-sink
and the console use → IRSA/Pod Identity, with the same SDK default chain and no code change; KafkaTopics/KafkaUsers applied by script →
tenant claims (Phase 1).

## Known residue

Transactional ids (`ex11.market-sim.*`, `ex11.lab-consumer.*`) expire on the brokers after `transactional.id.expiration.ms` (7 days); they
can't be listed or deleted without cluster admin rights. Polaris drops the Iceberg tables without purging their files
(the catalog doesn't enable it), so `teardown.sh` removes `lakehouse/warehouse/ex11_markets/` with RustFS's root keys. A record lake-sink sent to a DLQ is sent again when its batch
is replayed (at-least-once); the DLQs are deleted with the topics. The namespace and its Spark `spark` ServiceAccount are
platform-owned and stay, and so do the (then empty) ClickHouse database `ex11_markets` and its users.
