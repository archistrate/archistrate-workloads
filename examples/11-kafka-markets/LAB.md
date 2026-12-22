# The lab: break Kafka on purpose

30 experiments on a running market-data pipeline: a generator, Kafka, consumers, a lake and Spark. Each one is a script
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
```

A script exits non-zero when a check didn't hold. That is a result too: read it before you rerun. Afterwards the
components have the settings they had before (also after a failure or Ctrl-C), and the scratch topics are gone;
`--keep` keeps them. The groups stay until `teardown.sh`.

**Before you start.** The experiments share the 8 lab consumers and the live stream: run one at a time. R1, R2, B5 and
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

D1 (`acks` against a dead leader) and D2 (`min.insync.replicas`, quorum loss) stop brokers of the shared cluster. They
come with K.6b, with O1, O2 and O4.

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

## Administration, security, monitoring

| | Question | Script turns | Ch. |
|---|---|---|---|
| **A1** | What does a click in the console do, with whose rights, and who can tell afterwards? | every admin action | 5, 11 |
| **A2** | Who is refused, and what happens to a connection whose token expires? | ACL probes, token lifetime | 11 |
| **O3** | Three tools show the lag of one group. Do they agree, and is it the number you want? | a slow, then paused consumer | 13 |

**Kafka 4.3 against the book.** There is no ZooKeeper (ch. 6, 12): the brokers are their own KRaft quorum, visible in
the console's Brokers panel.

## Runs worth keeping

None yet. The verify session of K.6a runs everything on the cluster; the runs quoted here are chosen from those, each
with its explanation.
