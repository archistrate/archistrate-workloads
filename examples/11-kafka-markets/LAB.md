# The lab: break Kafka on purpose

36 experiments on a running market-data pipeline: a generator, Kafka, consumers, a lake, Spark and ClickHouse. Each one is a script
that predicts, breaks one thing, collects evidence and restores. **You** explain what happened. The design is in
[DESIGN.md](DESIGN.md) §11; the chapters are those of *Kafka: The Definitive Guide*, 2nd ed.

## How to work with it

1. **Predict.** Read the question below and write your answer down. The script prints its own prediction into the
   results file, so don't open it yet.
2. **Run it.** `experiments/<id>.sh` (`--help` lists its options). Follow it in the console's Lab area: every action
   of a script is a Lab action, and the Timeline panel marks it.
3. **Read the evidence** in `experiments/results/<id>/<UTC>.md`: the steps, the tables, and each check with the value
   behind it. The raw evidence is in the `.json` next to it, the lag samples in the `.csv`.
4. **Explain.** The file ends with prompts and two empty sections, the explanation and the production takeaway.
5. **Change one thing** and run it again. The options are there for that.

```bash
experiments/G7.sh                      # one experiment
experiments/run-all.sh groups D6 S4    # a theme and two more
experiments/run-all.sh                 # everything that stays inside the example
experiments/run-all.sh pipelines       # A3: only with ClickHouse and Kafka Connect
EX11_DISRUPTIVE=1 experiments/run-all.sh brokers    # stops shared brokers: read "Broker failures" first
```

A script exits non-zero when a check didn't hold. That is a result too: read it before you rerun. Afterwards the
components have the settings they had before (also after a failure or Ctrl-C), and the scratch topics are gone;
`--keep` keeps them. The groups stay until `teardown.sh`.

**Before you start.** `verify.sh` expects a fresh deploy: run it before the experiments, not after. The experiments share the 8 lab consumers and the live stream: run one at a time. R1, R2, B5 and
S1–S3 start Spark (≈ 2.8 GiB). The live ones (D4, D5, R1, R2, B4, B5, S1–S3) wait for a simulated day with enough time
left; the night between two days takes 5 minutes. B2 and B3 stop the live stream and set a quota on the generator.

## Partitioning

| | Question | Script turns | Ch. |
|---|---|---|---|
| **G7** | Same events, with and without keys, six consumers: what happens to the order of one security? | `key_mode` | 3, 4 |
| **G1** | Half of all events are about one security. What do five more consumers buy? | `skew`, `partitioner` | 3, 4 |
| **G2** | A topic grows from 3 to 6 partitions while the producer writes. What breaks, and for whom? | partitions of a scratch topic | 3, 4 |
| **G4** | 8 consumers, 6 partitions. What do the other two do? | instances | 4 |

G2 and G7 have to show the order in which a *group* processes records, which no single partition log contains. So
the six consumers copy what they process into a topic with one partition: its log is that order.

## Consumer groups

| | Question | Script turns | Ch. |
|---|---|---|---|
| **G6** | One of two consumers stops, crashes, or pauses. Which partitions move, when, and what is processed twice? | `--variant`, `--protocol` | 4 |
| **G3** | A third consumer joins two. What do the first two have to give up under each protocol? | assignor, `group_protocol` | 4 |
| **G5** | A pod is deleted and comes back. Does the rest of the group notice? | `static_membership` | 4 |
| **G8** | A consumer loses its network but not its life. Who processes its partitions? | a blackhole route in the pod | 4, 8 |

**Kafka 4.3 against the book.** KIP-848's `consumer` protocol is newer than the 2nd edition: the broker computes the
assignment and there is no group-wide barrier. The session timeout moves to the broker with it.

## Backpressure

| | Question | Script turns | Ch. |
|---|---|---|---|
| **B1** | A 10× burst for 30 s. How fast does the lag grow, and how long does it take to go away? | two runs into one topic | 4 |
| **B7** | Processing a batch takes longer than `max.poll.interval.ms`. What does the group achieve in a minute? | `max_poll_records` | 4 |
| **B4** | The destination gets slow. Where does the backlog live? | `upload_delay_ms`, `upload_queue` | 4 |
| **B2** | A producer goes over its quota. Which error does it get? | KafkaUser quota | 3 |
| **B3** | The producer's buffer is full. What are the options? | `buffer_kb`, `on_full` | 3 |
| **B6** | What does a second of `linger.ms` cost, and what does it buy? | `linger_ms` | 3 |
| **B5** | Spark starts with hours of backlog. How large is its first batch? | `max_offsets_per_trigger` | 14 |

**Kafka 4.3 against the book.** Kafka 4.0 changed the Java producer's default `linger.ms` from 0 to 5. librdkafka has
no `max.poll.records`: the lab consumer implements it as the number of records it processes between two polls.

## Delivery guarantees

| | Question | Script turns | Ch. |
|---|---|---|---|
| **D6** | A consumer dies in the middle of a batch. What is lost, and what is done twice? | `commit`, `crash_after` | 4, 7, 8 |
| **D3** | A transaction aborts, another stays open. What does each isolation level see? | `ex11-lab tx-copy` | 8 |
| **D4** | An idempotent producer is killed and restarted. Are there duplicates? | `delivery` | 8 |
| **D5** | A sink dies between the upload and the commit. What does the lake look like? | rotation by record time or by clock | 7, 9 |

**Kafka 4.3 against the book.** librdkafka's `enable.idempotence` is off by default, Java's is on. The cluster-wide
`IdempotentWrite` ACL is gone.

D1 (`acks` against a dead leader) and D2 (`min.insync.replicas`, quorum loss) are under "Broker failures".

## Broker failures

**These stop brokers of the shared cluster.** Every topic and every consumer on it feels them, so they run only with
`EX11_DISRUPTIVE=1`. Make sure nobody else needs Kafka for that time.

| | Question | Script turns | Ch. |
|---|---|---|---|
| **O4** | The leader of a partition is stopped, then crashes. Who can't write, and for how long? | SIGTERM, SIGKILL | 6, 7 |
| **O1** | A broker is down for maintenance. What do the others report, and what is different when it is back? | a cordoned node | 6, 13 |
| **D1** | Three producers with acks=0, 1 and all, one dying leader. What were they told, and what is in the topic? | `acks`, `--cut-s` | 3, 7 |
| **D2** | `min.insync.replicas=2`, and one broker goes, then another. Which error does whom get? | `--second stop`, `--second cut` | 7 |
| **O2** | A broker restarts. Who gives it its partitions back, and what if they aren't equally busy? | an election, Cruise Control | 6, 12 |

O4, O1, D1 and D2 take 2–4 minutes each. O2 takes 12, because switching Cruise Control on and off rolls all three
brokers each time; it needs the platform repo next to this one (`scripts/kafka/`).

**If something goes wrong.** Each script puts the cluster back when it exits, also after a failure or Ctrl-C, and a
watchdog does it if the script is killed. To be sure, or to look at the cluster afterwards:

```bash
experiments/restore-brokers.sh            # repair, then check
experiments/restore-brokers.sh --check    # only check: brokers, ISRs, Kafka CR, Cruise Control, Argo CD, other consumers
```

**Kafka 4.3 against the book.** Without ZooKeeper the controllers are the brokers' own Raft quorum, so losing two of
three combined nodes also stops every election (D2). KRaft notices a dead broker by its missing heartbeats
(`broker.session.timeout.ms`, 9 s), not by a closed session. A broker that restarts faster than that follows its
leaders again before the controller has noticed that it was gone (O4).

## Replay

| | Question | Script turns | Ch. |
|---|---|---|---|
| **R1** | Rebuild the last minutes from a timestamp, next to the running system. Is the result the same? | a new group and prefix; `starting_timestamp` | 4, 12 |
| **R3** | The same seed again, at another speed and into other partitions. Is it the same day? | `seed` | 8 |
| **R4** | A consumer comes back, and its committed offset is no longer in the log. What does it tell you? | DeleteRecords | 4, 6 |
| **R2** | A stream restarts without its checkpoint. What goes wrong with `latest`, and with `earliest`? | `checkpoint`, `starting_offsets` | 14 |

R2 leaves duplicate bars in `bars_1m` on purpose. The other Spark experiments compare with what the table held when
they started.

## State

| | Question | Script turns | Ch. |
|---|---|---|---|
| **S1** | 10% of the events are late. How many are missing from the bars, and can you prove which? | `late_pct`, the watermark | 14 |
| **S2** | What does waiting longer for late events cost? | `watermark_s` | 14 |
| **S3** | The Spark driver is killed. Which bars are written twice? | the driver pod | 14 |
| **S4** | What is left of a compacted topic, and when? | `segment.ms`, tombstones | 6 |

The book's ch. 14 computes stock-market statistics with Kafka Streams. The bars stream here is the Spark version of
that example: the same windows and the same late-event problem, with an external table as the result.

## Pipelines into a database

| | Question | Script turns | Ch. |
|---|---|---|---|
| **A3** | The same records reach ClickHouse through its Kafka engine, a consumer of our own and Kafka Connect. Each is killed with work in flight. Which table is still right, and is "exactly once" true? | crashes of `ch-sink`, `lake-sink` and the Connect worker; a control connector without `exactlyOnce` | 8, 9 |

It needs the platform's ClickHouse and Kafka Connect grants (`EX11_CONNECT=1 ./deploy.sh`), and a simulated day with 15
minutes left. The Kafka engine lives inside the shared ClickHouse, so its part runs only with `EX11_DISRUPTIVE=1`: one
server loses the brokers for a minute, and every application's Kafka tables on that server wait.

**The control matters.** "No duplicates" after a crash proves nothing if the crash hit an idle moment. The same connector
without `exactlyOnce` runs in the same worker and dies with it: its duplicates show that there was something to repeat.

## Administration, security, monitoring

| | Question | Script turns | Ch. |
|---|---|---|---|
| **A1** | What does a click in the console do, with whose rights, and who can tell afterwards? | every admin action | 5, 11 |
| **A2** | Who is refused, and what happens to a connection whose token expires? | ACL probes, token lifetime | 11 |
| **O3** | Three tools show the lag of one group. Do they agree, and is it the number you want? | a slow, then paused consumer | 13 |

**Kafka 4.3 against the book.** There is no ZooKeeper (ch. 6, 12): the brokers are their own KRaft quorum, visible in
the console's Brokers panel.

## Runs worth keeping

From the verify sessions of K.6a and K.6b (2026-12-22, kind on a Mac mini, three brokers). The results files aren't in Git, so the
numbers are here. The explanations say what the evidence shows; the ones in your own results files are yours to write.

### Groups: three ways to disappear

Two consumers, 6 partitions, `session.timeout.ms` 30 s in G5 and 10 s in G8. One of them goes away:

| | What the coordinator sees | Its partitions work again after | Done twice | Skipped |
|---|---|---|---|---|
| Clean stop (G6) | it leaves the group | 2.9 s | 0 | 0 |
| Crash, back with the same `group.instance.id` (G5) | nothing: the member is known | 3.1 s, and the other one never notices | – | – |
| Crash, back as a new member (G5) | an unknown member joins; the old one is still owed its session | 28.1 s | – | – |
| Cut off the network, alive (G8) | the heartbeats stop | 11.8 s | 4,169 | 0 |

**Explanation.** Only the member itself can end its session early. A stop does that, a crash can't, so the time to
recover is the session timeout unless the coordinator recognizes who came back. The consumer without a network is the
worst case: it keeps working on partitions that belong to somebody else, and learns it (`lost`, a refused commit) when it
is back.

**The first version of these two experiments proved nothing.** G8 used a NetworkPolicy, and nothing happened: kind's
network plugin checks new connections only, and a consumer keeps the ones it has. G5 used `kubectl delete --force
--grace-period=0`, which sounds like a crash and isn't: the process gets SIGTERM and 2 s, enough to commit and say goodbye.
**Takeaway:** check that the fault happened before you believe the recovery.

### Groups: what a third consumer costs (G3)

| Protocol | Join: revoked from the first two | Leave: revoked from the others | Longest time a partition had no owner |
|---|---|---|---|
| eager | 6 of 6 | 4 | 1.5 s |
| cooperative-sticky | 2 of 6 | 0 | 1.9 s |
| `consumer` (KIP-848) | 2 of 6 | 0 | 5.7 s |

**Explanation.** Eager stops everybody, for a short time. The other two only touch what moves, but those
partitions wait longer: under KIP-848 a member learns its part of the new assignment with its next heartbeat, 5 s apart by
default.

### Partitioning: one hot key (G1)

Half of all events are about one security. Its partition gets 59% of the topic, and with one consumer per partition that
one finishes after 49.6 s, the median one after 15.1 s. **Explanation.** A partition is the unit of parallelism, and a key
lives in one. Five more consumers can't help; a different key can.

### Backpressure: the drain, not the burst (B1)

| | records/s |
|---|---|
| The burst produces | 900 |
| The lag grows by | 655 |
| Afterwards it drains by | 243 |

30 s of burst left 19,559 records and took more than a minute to go away. **Explanation.** Growth + drain is the burst's
rate (898), whatever the consumer's speed: what it can't do during the burst it has to do in its spare capacity afterwards.

### Backpressure: a loop that looks busy (B7)

500 records of 20 ms between two polls, against a `max.poll.interval.ms` of 6 s. In a minute: 12 evictions, 8 refused commits,
3,972 records processed again, and **none of the 4,000 records committed**. With 100 records per poll the group drained them
without an eviction. **Explanation.** The work is done and thrown away: when the commit comes, the partition already
belongs to the other member, which starts the same batch. CPU and throughput look healthy; only the committed offset
tells.

### Delivery: when the crash comes in the middle (D6, D4)

| Consumer commits (D6) | Never done | Done twice |
|---|---|---|
| before processing | 250 | 0 |
| after processing | 0 | 20 |
| in the producer's transaction | 0 | 250, and 0 of them visible to `read_committed` |

| Producer, killed 3 times (D4) | Missing | Duplicates |
|---|---|---|
| idempotent | 0 | 290 |
| transactional | 0 | 0 |

**Explanation.** The commit's position decides which side of the crash is wrong, not whether one is. A transaction doesn't
prevent the second attempt either: it makes the first one invisible. Idempotence covers the retries of one producer
session, and a restart is a new session.

### Delivery: a sink that may write twice (D5)

lake-sink crashes with 270 records in its open batches. After the restart: no gap, no overlap. Then the same two minutes,
replayed twice into another prefix:

| A batch is cut by | Objects after the first replay | After the second | Overlapping batches |
|---|---|---|---|
| record time and offset | 36 | the same 36 | 0 |
| the wall clock | 12 | 24 | 6 |

**Explanation.** Committing after the upload prevents loss. It doesn't prevent the second write: the names do, because they
come from the input.

### State: late events (S1)

10% of the events up to 600 simulated seconds late, a watermark of 120. The batch job counts 66 trades more than the
stream, Spark reports 66 dropped rows, and all 56 bars that differ are explained by them. **Explanation.** The loss is
exact and silent: no error, no log line, only the counter `numRowsDroppedByWatermark`.

### State: what waiting costs (S2)

| Watermark | Rows of state | Of a minute's arrivals, added to it |
|---|---|---|
| 60 simulated s | 1,552 | none (−8%) |
| 1,200 simulated s | 10,715 | none (−41%) |

**Explanation.** The state holds what arrived during twice the delay, plus the open windows, and then stops growing: what
leaves equals what arrives. It even shrinks here, because trading slows down after the open.

### Brokers: a stop is not a crash (O4)

The leader of one of three partitions goes away. A probe writes without retries, a normal producer with them:

| | New leader after | acks=1: its partition, the others | acks=all: its partition, the others | A producer with retries |
|---|---|---|---|---|
| SIGTERM | 0.2 s | 0 s, 0 s | 0 s, 0 s | waits 0.1 s at most |
| SIGKILL | 7.6 s | 7.8 s, 0 s | 7.8 s, **4.3 s** | waits 7.9 s at most, no error, nothing lost or twice |

**Explanation.** A stopped broker hands its partitions over first. A crashed one can't, and the controller waits for
`broker.session.timeout.ms` before it believes it. acks=all needs every in-sync replica, and the dead broker is still one of
them on every partition, so even healthy leaders can't confirm anything.

**The other partitions didn't wait for the controller.** The container was restarted at once, and 4.6 s after the crash the
new process followed the leaders again, while the controller was still refusing to register it because its predecessor's
session was alive. Nobody had taken it out of the ISRs, so its fetches counted. Our first explanation, "until the session
times out, everywhere", was wrong, and the check that was supposed to prove it passed by a tenth of a second.
**Takeaway:** when a number holds but doesn't fit the explanation, the explanation is what needs work.

### Brokers: one down for maintenance (O1)

| Broker | Leads: before / down / back | Under-replicated: before / down / back |
|---|---|---|
| 0, stopped for 50 s | 41 / – / 0 | 0 / – / 0 |
| 1 | 42 / 65 / 65 | 0 / 65 / 0 |
| 2 | 46 / 64 / 64 | 0 / 64 / 0 |

**Explanation.** With RF 3 on three brokers, every partition misses a replica, so each survivor reports as many as it leads.
60,000 events with acks=all went through meanwhile, none lost or twice: two in-sync replicas are enough. 5 s after the
broker was allowed back, everything was in sync again, and it led nothing: replicas return, leadership doesn't.

### Delivery: what the producer was told (D1)

The leader loses its followers for 15 s, goes on taking writes, and crashes. 18,000 events per producer:

| | Told "written" | In the topic | Lost | Longest wait of a record |
|---|---|---|---|---|
| acks=0 | nothing | 16,316 | 1,684 | 0.4 s |
| acks=1 | 18,000 | 16,317 | 1,683 | 0.6 s |
| acks=all, idempotent | 18,000 | 18,000 | 0 | 15.4 s |

**Explanation.** The new leader started at offset 1,454, because that was all it had. When the old one came back, it cut its
log to offset 1,454: the confirmed records existed once, and that copy was the wrong one. acks=all wasn't safer
by luck. It confirmed nothing for 15 s, and that wait is the price.

### Delivery: two brokers down, two different failures (D2)

`min.insync.replicas=2`. One broker down: no write fails. Then a second one, for 30 s:

| The second one | acks=all | acks=1 |
|---|---|---|
| is stopped | refused at once on every partition: `NOT_ENOUGH_REPLICAS` | accepted everywhere |
| loses its network | times out on every partition | times out where it led, accepted elsewhere |

**Explanation.** A stopped broker leaves the ISRs on its way out, so the survivor knows that it is alone. One that
vanishes stays in them, because removing it takes a controller, and the quorum went with it: one of three voters is no majority.
Same number of brokers, but a producer sees an error in one case and silence in the other.

### Brokers: even counts, uneven load (O2)

After a restart, broker 0 led none of its partitions; an election gave them all back. Then a busy topic with its leaders
8-2-2 and an idle one with 0-6-6:

| Broker | Leads of their 24 partitions | Share of the records | After Cruise Control: leads | Share of the records |
|---|---|---|---|---|
| 0 | 8 | 64% | 4 | 29% |
| 1 | 8 | 17% | 10 | 35% |
| 2 | 8 | 19% | 10 | 36% |

**Explanation.** Every broker leads eight partitions, and every leader is the preferred one, so an election has nothing to do.
Only something that measures the load sees the problem. Cruise Control moved four leaderships and no data, and the counts are
uneven now because the load is even.

### Replay: a stream without its checkpoint (R2)

The bars stream is down for a minute, then starts again:

| With | New bars | Of them twice | Minutes without a bar |
|---|---|---|---|
| its checkpoint | 1,149 | 0 | 0 |
| a new one, `latest` | 36 | 0 | 18 |
| a new one, `earliest` | 2,050 | 2,050 | 0 |

**Explanation.** Kafka doesn't know where the stream was: Spark commits no offsets, so only the checkpoint does. Without it
the choice is between losing minutes and writing bars twice. 18 minutes for one minute of downtime, because the
simulated clock runs at 10×, and the start itself takes time.

### Replay: rebuilding next to the running system (R1)

From a timestamp four minutes back, a second sink with its own group and prefix wrote 78 objects over 6 partitions: the
same names, sizes and ETags as the live sink's. Spark, started from the same timestamp with a new checkpoint, produced
2,601 bars, all equal to the batch job's. **Explanation.** The replay is exact because the outputs depend on the input
only: a batch is cut by record time and offset, a bar by event time. Starting between two rotation boundaries would have changed
the first file of every partition.

