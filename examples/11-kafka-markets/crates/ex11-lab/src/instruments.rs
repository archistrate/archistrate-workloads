//! The experiments' instruments (K.6a, DESIGN §11): each does one thing the
//! console can't, and prints one line `RESULT <json>` for the script.
//!
//! * `audit`: what a run left in a topic: duplicates, gaps and per-key order,
//!   where each key went, and a hash of the content that ignores who wrote it when.
//! * `tx-copy`: consume-transform-produce where every Nth transaction aborts, and
//!   one stays open for a while: what each isolation level sees (D3).
//! * `compaction`: a compacted topic of its own, cleaned while it watches (S4).
//! * `reset-group`: commit a group's offsets at a time, for a group that doesn't exist yet (R1).
//! * `reauth`: one producer that outlives its token (A2).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::topics;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{ClientContext, Offset, Statistics, TopicPartitionList};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const TIMEOUT: Duration = Duration::from_secs(30);

pub fn result(v: &impl Serialize) -> Result<()> {
    println!("RESULT {}", serde_json::to_string(v)?);
    Ok(())
}

pub fn scratch(topic: &str) -> Result<()> {
    if !topic.starts_with(topics::SCRATCH_PREFIX) {
        bail!(
            "{topic} is not a scratch topic ({}*)",
            topics::SCRATCH_PREFIX
        );
    }
    Ok(())
}

/// Without the default context's error log: `PartitionEOF` is how a read ends here.
struct Quiet;
impl ClientContext for Quiet {
    fn error(&self, e: KafkaError, reason: &str) {
        if !matches!(e, KafkaError::Global(RDKafkaErrorCode::PartitionEOF)) {
            eprintln!("librdkafka: {e}: {reason}");
        }
    }
}
impl ConsumerContext for Quiet {}
type Reader = BaseConsumer<Quiet>;

/// A reader of whole topics that knows each partition's end (`enable.partition.eof`), in a Job's 128 MiB.
fn reader(env: &KafkaEnv, read_committed: bool) -> Result<Reader> {
    env.consumer(None, read_committed)?
        .set("enable.partition.eof", "true")
        .set("queued.max.messages.kbytes", "2048")
        .set("fetch.max.bytes", "1048576")
        .set("max.partition.fetch.bytes", "262144")
        .set("queued.min.messages", "1000")
        .create_with_context(Quiet)
        .context("creating a reader")
}

fn partitions<C: ConsumerContext>(c: &BaseConsumer<C>, topic: &str) -> Result<Vec<i32>> {
    let md = c
        .fetch_metadata(Some(topic), TIMEOUT)
        .with_context(|| format!("metadata of {topic}"))?;
    let t = md.topics().first().context("no topic metadata")?;
    if let Some(e) = t.error() {
        bail!("{topic}: {e:?}");
    }
    Ok(t.partitions().iter().map(|p| p.id()).collect())
}

/// Every record of `topic` the isolation level lets through, once each partition's end is reached.
fn read_all(
    c: &Reader,
    topic: &str,
    mut each: impl FnMut(&rdkafka::message::BorrowedMessage<'_>),
) -> Result<()> {
    let parts = partitions(c, topic)?;
    let mut tpl = TopicPartitionList::new();
    for p in &parts {
        tpl.add_partition_offset(topic, *p, Offset::Beginning)?;
    }
    c.assign(&tpl)?;
    let mut open: BTreeSet<i32> = parts.into_iter().collect();
    let mut quiet = Instant::now();
    while !open.is_empty() {
        match c.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => {
                each(&m);
                quiet = Instant::now();
            }
            Some(Err(KafkaError::PartitionEOF(p))) => {
                open.remove(&p);
            }
            Some(Err(e)) => eprintln!("reading {topic}: {e} (continuing)"),
            None => {}
        }
        if quiet.elapsed() > Duration::from_secs(60) {
            bail!("reading {topic}: no end of partitions {open:?} after 60 s without a record");
        }
    }
    c.unassign()?;
    Ok(())
}

// ---------------------------------------------------------------- audit

/// One (producer, security, day): its seqs run from 1 without a hole.
type Stream = (String, String, String);

#[derive(Debug, Default)]
pub struct Audit {
    records: u64,
    null_keys: u64,
    unparsed: u64,
    duplicates: u64,
    reordered: u64,
    seqs: HashMap<Stream, BTreeSet<u64>>,
    highest: HashMap<(i32, Stream), u64>,
    keys: BTreeMap<String, BTreeMap<i32, u64>>,
    per_partition: BTreeMap<i32, u64>,
    hash: [u64; 4],
}

impl Audit {
    /// Records in partition order. A record is `reordered` when its partition
    /// already had a later one of the same stream.
    pub fn add(&mut self, partition: i32, key: Option<&[u8]>, payload: &[u8]) {
        self.records += 1;
        *self.per_partition.entry(partition).or_default() += 1;
        self.null_keys += u64::from(key.is_none());
        let Ok(Value::Object(mut v)) = serde_json::from_slice(payload) else {
            self.unparsed += 1;
            return;
        };
        let text = |v: &serde_json::Map<String, Value>, k: &str| {
            v.get(k)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let Some(seq) = v.get("seq").and_then(Value::as_u64) else {
            self.unparsed += 1;
            return;
        };
        let security = text(&v, "security_id");
        let stream = (
            text(&v, "producer_id"),
            security.clone(),
            text(&v, "sim_date"),
        );
        *self
            .keys
            .entry(security)
            .or_default()
            .entry(partition)
            .or_default() += 1;
        let highest = self.highest.entry((partition, stream.clone())).or_default();
        if seq < *highest {
            self.reordered += 1;
        }
        *highest = seq.max(*highest);
        if !self.seqs.entry(stream).or_default().insert(seq) {
            self.duplicates += 1;
            return;
        }
        // Who wrote it, and when, isn't content: two runs of one seed hash the same.
        for k in ["producer_id", "event_id", "ingest_time"] {
            v.remove(k);
        }
        // A sum over the distinct records doesn't depend on their order.
        let d = Sha256::digest(serde_json::to_vec(&v).unwrap_or_default());
        for (h, b) in self.hash.iter_mut().zip(d.chunks_exact(8)) {
            *h = h.wrapping_add(u64::from_be_bytes(b.try_into().expect("8 bytes")));
        }
    }

    pub fn report(&self) -> Value {
        let distinct: u64 = self.seqs.values().map(|s| s.len() as u64).sum();
        let expected: u64 = self.seqs.values().filter_map(|s| s.last().copied()).sum();
        let top = self
            .keys
            .iter()
            .map(|(k, p)| (p.values().sum::<u64>(), k))
            .max();
        let split = self.keys.values().filter(|p| p.len() > 1).count();
        json!({
            "records": self.records,
            "distinct": distinct,
            "duplicates": self.duplicates,
            // Below each stream's last seq: a loss at the very end shows in `distinct` only.
            "missing": expected - distinct,
            "reordered": self.reordered,
            "unparsed": self.unparsed,
            "null_keys": self.null_keys,
            "keys": self.keys.len(),
            "keys_on_several_partitions": split,
            "most_partitions_of_a_key": self.keys.values().map(BTreeMap::len).max().unwrap_or(0),
            "top_key": top.map(|(n, k)| json!({
                "security_id": k, "records": n, "share": n as f64 / self.records.max(1) as f64,
                "partitions": self.keys[k].keys().collect::<Vec<_>>(),
            })),
            "partitions": self.per_partition.iter()
                .map(|(p, n)| json!({"partition": p, "records": n})).collect::<Vec<_>>(),
            "content_hash": self.hash.iter().map(|h| format!("{h:016x}")).collect::<String>(),
        })
    }
}

pub fn audit(env: &KafkaEnv, topic: &str, read_committed: bool) -> Result<bool> {
    let c = reader(env, read_committed)?;
    let mut a = Audit::default();
    read_all(&c, topic, |m| {
        a.add(m.partition(), m.key(), m.payload().unwrap_or_default())
    })?;
    let mut r = a.report();
    r["topic"] = topic.into();
    r["isolation"] = if read_committed {
        "read_committed"
    } else {
        "read_uncommitted"
    }
    .into();
    result(&r)?;
    Ok(true)
}

// ---------------------------------------------------------------- tx-copy (D3)

fn ends(c: &Reader, topic: &str, parts: &[i32]) -> Result<i64> {
    let mut sum = 0;
    for p in parts {
        sum += c.fetch_watermarks(topic, *p, TIMEOUT)?.1;
    }
    Ok(sum)
}

fn count(c: &Reader, topic: &str) -> Result<u64> {
    let mut n = 0;
    read_all(c, topic, |_| n += 1)?;
    Ok(n)
}

pub struct TxCopy {
    pub source: String,
    pub target: String,
    pub batch: usize,
    pub abort_every: usize,
    pub hold_s: u64,
}

pub async fn tx_copy(env: &KafkaEnv, o: &TxCopy) -> Result<bool> {
    scratch(&o.target)?;
    if o.batch == 0 || o.abort_every < 2 {
        bail!("--batch must be at least 1 and --abort-every at least 2");
    }
    let (committed, uncommitted) = (reader(env, true)?, reader(env, false)?);
    let parts = partitions(&committed, &o.target)?;
    let mut records: Vec<(Option<Vec<u8>>, Vec<u8>)> = Vec::new();
    read_all(&committed, &o.source, |m| {
        records.push((
            m.key().map(<[u8]>::to_vec),
            m.payload().unwrap_or_default().to_vec(),
        ))
    })?;
    let mut settings = ProducerSettings {
        acks: Acks::All,
        idempotence: true,
        linger_ms: 20,
        transactional_id: None,
    };
    let plain: FutureProducer = env.producer(&settings)?.create()?;
    settings.transactional_id = Some("ex11.lab.tx-copy".into());
    let txn: FutureProducer = env.producer(&settings)?.create()?;
    let blocking = |f: &dyn Fn() -> rdkafka::error::KafkaResult<()>| tokio::task::block_in_place(f);
    blocking(&|| txn.init_transactions(TIMEOUT)).context("init_transactions")?;

    async fn write(
        p: &FutureProducer,
        topic: &str,
        chunk: &[(Option<Vec<u8>>, Vec<u8>)],
    ) -> Result<()> {
        let sends = chunk.iter().map(|(k, v)| {
            let mut r = FutureRecord::to(topic).payload(v);
            if let Some(k) = k {
                r = r.key(k);
            }
            p.send_result(r).map_err(|(e, _)| e)
        });
        let futures = sends.collect::<std::result::Result<Vec<_>, _>>()?;
        for f in futures {
            f.await?.map_err(|(e, _)| e)?;
        }
        Ok(())
    }

    let (mut kept, mut aborted, mut commits, mut aborts) = (0u64, 0u64, 0u64, 0u64);
    for (i, chunk) in records.chunks(o.batch).enumerate() {
        blocking(&|| txn.begin_transaction())?;
        // Acknowledged by the brokers in both cases: an aborted record is in the log.
        write(&txn, &o.target, chunk).await?;
        if (i + 1) % o.abort_every == 0 {
            blocking(&|| txn.abort_transaction(TIMEOUT))?;
            aborted += chunk.len() as u64;
            aborts += 1;
        } else {
            blocking(&|| txn.commit_transaction(TIMEOUT))?;
            kept += chunk.len() as u64;
            commits += 1;
        }
    }

    // One transaction stays open. The records written after it, by a producer
    // without transactions, are acknowledged and still invisible to read_committed.
    let some = &records[..records.len().min(o.batch)];
    blocking(&|| txn.begin_transaction())?;
    write(&txn, &o.target, some).await?;
    write(&plain, &o.target, some).await?;
    let held = Instant::now();
    let (high, stable) = (
        ends(&uncommitted, &o.target, &parts)?,
        ends(&committed, &o.target, &parts)?,
    );
    let (seen_open, all_open) = (
        count(&committed, &o.target)?,
        count(&uncommitted, &o.target)?,
    );
    tokio::time::sleep(Duration::from_secs(o.hold_s).saturating_sub(held.elapsed())).await;
    let stable_after_hold = ends(&committed, &o.target, &parts)?;
    blocking(&|| txn.commit_transaction(TIMEOUT))?;
    let deadline = Instant::now() + TIMEOUT;
    let mut stable_after = ends(&committed, &o.target, &parts)?;
    let high_after = ends(&uncommitted, &o.target, &parts)?;
    while stable_after < high_after && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
        stable_after = ends(&committed, &o.target, &parts)?;
    }
    result(&json!({
        "source_records": records.len(), "transactions": {"committed": commits, "aborted": aborts},
        "records_committed": kept, "records_aborted": aborted,
        "while_open": {
            "open_transaction_records": some.len(), "plain_records_after_it": some.len(),
            "high_watermark": high, "last_stable_offset": stable, "held_back": high - stable,
            "last_stable_offset_after_hold": stable_after_hold, "held_s": held.elapsed().as_secs_f64(),
            "read_committed": seen_open, "read_uncommitted": all_open,
        },
        "after_commit": {
            "high_watermark": high_after, "last_stable_offset": stable_after,
            "read_committed": count(&committed, &o.target)?,
            "read_uncommitted": count(&uncommitted, &o.target)?,
        },
    }))?;
    Ok(true)
}

// ---------------------------------------------------------------- compaction (S4)

#[derive(Debug, Default, Clone, PartialEq, Serialize)]
pub struct Contents {
    pub records: usize,
    pub keys_with_a_value: usize,
    pub tombstones: usize,
    /// Records of the key that the active segment holds several times.
    pub hot_key_records: usize,
    /// Records of the other live keys beyond one each.
    pub stale: usize,
    /// Every live key's last record is the last one written.
    pub latest_kept: bool,
}

pub fn contents(
    log: &[(String, Option<String>)],
    latest: &BTreeMap<String, String>,
    hot: &str,
) -> Contents {
    let mut per_key: BTreeMap<&str, Vec<Option<&str>>> = BTreeMap::new();
    for (k, v) in log {
        per_key.entry(k).or_default().push(v.as_deref());
    }
    let live = |k: &str| latest.contains_key(k);
    Contents {
        records: log.len(),
        keys_with_a_value: per_key
            .values()
            .filter(|v| v.last().is_some_and(Option::is_some))
            .count(),
        tombstones: log.iter().filter(|(_, v)| v.is_none()).count(),
        hot_key_records: per_key.get(hot).map_or(0, Vec::len),
        stale: per_key
            .iter()
            .filter(|(k, _)| live(k) && **k != hot)
            .map(|(_, v)| v.len() - 1)
            .sum(),
        latest_kept: latest.iter().all(|(k, v)| {
            per_key
                .get(k.as_str())
                .and_then(|r| r.last().copied().flatten())
                == Some(v)
        }),
    }
}

pub async fn compaction(env: &KafkaEnv, topic: &str, segment_ms: u64, within: u64) -> Result<bool> {
    scratch(topic)?;
    const KEYS: usize = 20;
    const VERSIONS: usize = 50;
    const DELETED: usize = 5;
    const HOT_AGAIN: usize = 3;
    let admin: AdminClient<DefaultClientContext> = env.base()?.create().context("admin client")?;
    let opts = AdminOptions::new().operation_timeout(Some(TIMEOUT));
    let segment = segment_ms.to_string();
    let new = NewTopic::new(topic, 1, TopicReplication::Fixed(3))
        .set("cleanup.policy", "compact")
        .set("min.insync.replicas", "2")
        .set("segment.ms", &segment)
        .set("min.cleanable.dirty.ratio", "0.01")
        .set("delete.retention.ms", "1000");
    for r in admin.create_topics([&new], &opts).await? {
        r.map_err(|(t, e)| anyhow::anyhow!("creating {t}: {e:?}"))?;
    }
    let p: FutureProducer = env
        .producer(&ProducerSettings {
            acks: Acks::All,
            idempotence: true,
            linger_ms: 5,
            transactional_id: None,
        })?
        .create()?;
    let put = async |k: &str, v: Option<&str>| -> Result<()> {
        let mut r = FutureRecord::<str, str>::to(topic).key(k);
        if let Some(v) = v {
            r = r.payload(v);
        }
        p.send(r, TIMEOUT).await.map_err(|(e, _)| e)?;
        Ok(())
    };
    let key = |i: usize| format!("key-{i:02}");
    let hot = key(KEYS - 1);
    let mut latest: BTreeMap<String, String> = BTreeMap::new();
    let mut written = 0;
    for v in 0..VERSIONS {
        for i in 0..KEYS {
            let value = format!("v{v}");
            put(&key(i), Some(&value)).await?;
            latest.insert(key(i), value);
            written += 1;
        }
    }
    for i in 0..DELETED {
        put(&key(i), None).await?;
        latest.remove(&key(i));
        written += 1;
    }
    // The next record finds the segment older than segment.ms and rolls it: what
    // is above can be compacted, what follows sits in the active segment.
    tokio::time::sleep(Duration::from_millis(segment_ms + 1000)).await;
    for n in 0..HOT_AGAIN {
        let value = format!("again{n}");
        put(&hot, Some(&value)).await?;
        latest.insert(hot.clone(), value);
        written += 1;
    }
    let c = reader(env, true)?;
    let look = |latest: &BTreeMap<String, String>| -> Result<Contents> {
        let mut log = Vec::new();
        read_all(&c, topic, |m| {
            let s = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
            log.push((s(m.key().unwrap_or_default()), m.payload().map(s)));
        })?;
        Ok(contents(&log, latest, &hot))
    };
    let before = look(&latest)?;
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(within);
    let wait = async |done: &dyn Fn(&Contents) -> bool,
                      latest: &BTreeMap<String, String>|
           -> Result<(Contents, bool)> {
        loop {
            let now = look(latest)?;
            if done(&now) || Instant::now() >= deadline {
                let ok = done(&now);
                return Ok((now, ok));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    };
    let (compacted, ok1) = wait(&|c| c.stale == 0, &latest).await?;
    let compacted_s = t0.elapsed().as_secs_f64();
    // A tombstone outlives the pass that first sees it by delete.retention.ms, so
    // that a slow reader still learns of the delete; a later pass removes it. That
    // pass needs something new to clean: another closed segment.
    let (gone, ok2) = loop {
        put(&hot, Some("filler")).await?;
        latest.insert(hot.clone(), "filler".into());
        tokio::time::sleep(Duration::from_millis(segment_ms + 1000)).await;
        let now = look(&latest)?;
        if now.tombstones == 0 || Instant::now() >= deadline {
            let ok = now.tombstones == 0;
            break (now, ok);
        }
    };
    let gone_s = t0.elapsed().as_secs_f64();
    result(&json!({
        "topic": topic, "written": written, "keys": KEYS, "versions": VERSIONS, "deleted_keys": DELETED,
        "written_again_in_the_active_segment": HOT_AGAIN, "segment_ms": segment_ms,
        "before": before,
        "compacted": compacted, "compacted_after_s": compacted_s,
        "tombstones_gone": gone, "tombstones_gone_after_s": gone_s,
        "reached": ok1 && ok2,
    }))?;
    Ok(true)
}

// ---------------------------------------------------------------- reset-group (R1)

pub fn reset_group(env: &KafkaEnv, group: &str, topic: &str, timestamp: &str) -> Result<bool> {
    if !group.starts_with(topics::PREFIX) {
        bail!("{group}: groups must start with {}", topics::PREFIX);
    }
    let ms = chrono::DateTime::parse_from_rfc3339(timestamp)
        .context("--timestamp is not RFC 3339")?
        .timestamp_millis();
    let c: BaseConsumer = env.consumer(Some(group), true)?.create()?;
    let mut ask = TopicPartitionList::new();
    for p in partitions(&c, topic)? {
        ask.add_partition_offset(topic, p, Offset::Offset(ms))?;
    }
    let found = c.offsets_for_times(ask, TIMEOUT)?;
    let mut commit = TopicPartitionList::new();
    let mut rows = Vec::new();
    for e in found.elements() {
        // No record at or after the time: the log end.
        let offset = match e.offset() {
            Offset::Offset(o) => o,
            _ => c.fetch_watermarks(topic, e.partition(), TIMEOUT)?.1,
        };
        commit.add_partition_offset(topic, e.partition(), Offset::Offset(offset))?;
        rows.push(json!({"partition": e.partition(), "offset": offset}));
    }
    // A commit from outside a generation: the coordinator takes it only while the group has no member.
    c.commit(&commit, CommitMode::Sync)
        .with_context(|| format!("committing the offsets of {group}"))?;
    result(&json!({"group": group, "topic": topic, "timestamp": timestamp, "offsets": rows}))?;
    Ok(true)
}

// ---------------------------------------------------------------- reauth (A2)

#[derive(Clone, Default)]
struct Connections {
    /// (connects, disconnects) since the client started, over its brokers.
    seen: Arc<Mutex<(i64, i64)>>,
    errors: Arc<Mutex<Vec<String>>>,
}

impl ClientContext for Connections {
    fn stats(&self, s: Statistics) {
        let sum = |f: fn(&rdkafka::statistics::Broker) -> Option<i64>| -> i64 {
            s.brokers.values().filter_map(f).sum()
        };
        *self.seen.lock().expect("stats lock") = (sum(|b| b.connects), sum(|b| b.disconnects));
    }
    fn error(&self, _: KafkaError, reason: &str) {
        self.errors
            .lock()
            .expect("errors lock")
            .push(reason.to_owned());
    }
}

pub async fn reauth(env: &KafkaEnv, topic: &str, seconds: u64) -> Result<bool> {
    scratch(topic)?;
    let ctx = Connections::default();
    let mut cfg = env.producer(&ProducerSettings {
        acks: Acks::All,
        idempotence: false,
        linger_ms: 0,
        transactional_id: None,
    })?;
    cfg.set("statistics.interval.ms", "1000")
        .set("message.timeout.ms", "20000");
    let p: FutureProducer<Connections> = cfg.create_with_context(ctx.clone())?;
    // The bootstrap connection and each leader's settle first.
    const SETTLE: u64 = 10;
    let (mut acked, mut failed, mut warm) = (0u64, Vec::new(), (0, 0));
    let t0 = Instant::now();
    for i in 0..seconds {
        if i == SETTLE {
            warm = *ctx.seen.lock().expect("stats lock");
        }
        let value = format!("{{\"probe\":\"reauth\",\"n\":{i}}}");
        match p
            .send(
                FutureRecord::<str, str>::to(topic)
                    .key("reauth")
                    .payload(&value),
                Timeout::After(TIMEOUT),
            )
            .await
        {
            Ok(_) => acked += 1,
            Err((e, _)) => failed.push(format!("{i} s: {e}")),
        }
        let due = Duration::from_secs(i + 1);
        tokio::time::sleep(due.saturating_sub(t0.elapsed())).await;
    }
    let end = *ctx.seen.lock().expect("stats lock");
    let errors = ctx.errors.lock().expect("errors lock").clone();
    result(&json!({
        "seconds": t0.elapsed().as_secs(), "sent": seconds, "acked": acked, "failed": failed,
        "connects": end.0, "disconnects": end.1,
        "disconnects_after_settling": end.1 - warm.1, "connects_after_settling": end.0 - warm.0,
        "client_errors": errors,
    }))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade(producer: &str, security: &str, seq: u64, ingest: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "producer_id": producer, "security_id": security, "sim_date": "2026-01-05", "seq": seq,
            "event_id": format!("{producer}:trade:{security}:2026-01-05:{seq}"), "ingest_time": ingest,
            "price": 10.5 + seq as f64,
        }))
        .unwrap()
    }

    #[test]
    fn audit_counts_duplicates_gaps_order_and_placement() {
        let mut a = Audit::default();
        // A on partition 0: 1, 3, 2, 3 again, 6 (4 and 5 missing); B on 0 and 1.
        for seq in [1, 3, 2, 3, 6] {
            a.add(0, Some(b"A"), &trade("p", "A", seq, "t"));
        }
        a.add(0, Some(b"B"), &trade("p", "B", 1, "t"));
        a.add(1, None, &trade("p", "B", 2, "t"));
        a.add(1, None, b"not json");
        let r = a.report();
        let got = [
            "records",
            "distinct",
            "duplicates",
            "missing",
            "reordered",
            "unparsed",
            "null_keys",
            "keys_on_several_partitions",
        ]
        .map(|k| r[k].as_u64().unwrap());
        assert_eq!(got, [8, 6, 1, 2, 1, 1, 2, 1]);
        assert_eq!(r["top_key"]["security_id"], "A");
    }

    #[test]
    fn the_content_hash_ignores_the_writer_the_order_and_duplicates() {
        let hash = |records: &[(&str, u64, &str)]| {
            let mut a = Audit::default();
            for (p, seq, t) in records {
                a.add(0, None, &trade(p, "A", *seq, t));
            }
            a.report()["content_hash"].clone()
        };
        let one = hash(&[("run1", 1, "10:00"), ("run1", 2, "10:01")]);
        assert_eq!(
            one,
            hash(&[
                ("run2", 2, "11:00"),
                ("run2", 1, "11:01"),
                ("run2", 1, "11:02")
            ])
        );
        assert_ne!(one, hash(&[("run1", 1, "10:00"), ("run1", 3, "10:01")]));
        assert_ne!(one, hash(&[("run1", 1, "10:00")]));
    }

    #[test]
    fn compaction_contents() {
        let log: Vec<(String, Option<String>)> = [
            ("a", Some("1")),
            ("a", Some("2")),
            ("b", None),
            ("hot", Some("1")),
            ("hot", Some("2")),
        ]
        .map(|(k, v)| (k.to_owned(), v.map(str::to_owned)))
        .into();
        let latest = BTreeMap::from([
            ("a".to_owned(), "2".to_owned()),
            ("hot".to_owned(), "2".to_owned()),
        ]);
        let c = contents(&log, &latest, "hot");
        assert_eq!(
            c,
            Contents {
                records: 5,
                keys_with_a_value: 2,
                tombstones: 1,
                hot_key_records: 2,
                stale: 1,
                latest_kept: true
            }
        );
        // The latest value of `a` was cleaned away: that is a loss, not a compaction.
        assert!(!contents(&log[..1], &latest, "hot").latest_kept);
    }
}
