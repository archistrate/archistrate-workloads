//! The consumer thread, the upload worker and the state they share (DESIGN §7.1).
//!
//! * The consumer thread polls a `BaseConsumer` (every 200 ms even while paused,
//!   so the member never exceeds `max.poll.interval.ms`), applies the spec, cuts
//!   deterministic batches and hands closed ones to the upload worker.
//! * The upload worker writes a batch's objects (and its poison records to the
//!   topic's DLQ), then stores and commits the offset after the batch. One batch
//!   at a time, in order, so a partition's commits never skip a batch.
//! * Backpressure: when `upload_queue` closed batches wait, the consumer thread
//!   pauses its partitions until the queue drains.
//! * A revoke drops the revoked partitions' open batches (the new owner replays
//!   them from the committed offset) and commits what was uploaded; queued
//!   batches of a revoked partition are skipped (their epoch is stale).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use aws_sdk_s3::error::DisplayErrorContext;
use aws_sdk_s3::primitives::ByteStream;
use ex11_common::control::{GroupProtocol, LakeSinkKnobs, LakeSinkSpec};
use ex11_common::kafka::KafkaEnv;
use ex11_common::lake::ObjectName;
use ex11_common::plane::SpecView;
use ex11_common::{schemas, topics};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::KafkaResult;
use rdkafka::message::{BorrowedMessage, Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientContext, Statistics, TopicPartitionList};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{error, info, warn};

use crate::batch::{Batch, Batcher, Body, Limits, Poison, Record};
use crate::rows;

pub const COMPONENT: &str = "lake-sink";

/// One partition as librdkafka's statistics see it (−1 = unknown).
#[derive(Debug, Clone, Copy)]
pub struct PartStats {
    pub committed: i64,
    pub high: i64,
    pub position: i64,
    pub lag: i64,
}

#[derive(Default)]
pub struct Counters {
    pub trades: AtomicU64,
    pub quotes: AtomicU64,
    pub poison: AtomicU64,
    pub batches: AtomicU64,
    pub objects: AtomicU64,
    pub rows: AtomicU64,
    pub bytes: AtomicU64,
    pub upload_errors: AtomicU64,
    pub dropped_batches: AtomicU64,
    pub commits: AtomicU64,
}

impl Counters {
    pub fn get(c: &AtomicU64) -> u64 {
        c.load(Ordering::Relaxed)
    }
}

pub type SinkConsumer = BaseConsumer<SinkCtx>;

pub struct Shared {
    pub group: String,
    pub knobs: RwLock<LakeSinkKnobs>,
    pub generation: AtomicU64,
    pub spec_error: Mutex<Option<String>>,
    pub upload_error: Mutex<Option<String>>,
    epochs: Mutex<HashMap<(String, i32), u64>>,
    revoked: Mutex<Vec<(String, i32)>>,
    pub assigned: Mutex<BTreeSet<(String, i32)>>,
    assignment_changed: AtomicBool,
    pub stats: Mutex<BTreeMap<(String, i32), PartStats>>,
    /// (topic, partition, first offset, records) of the open batches.
    pub open: Mutex<Vec<(String, i32, i64, u64)>>,
    pub queued: AtomicUsize,
    pub paused: AtomicBool,
    pub backpressure: AtomicBool,
    pub protocol: RwLock<String>,
    pub counters: Counters,
    pub ready: AtomicBool,
    pub consumer: RwLock<Option<Arc<SinkConsumer>>>,
    events: mpsc::UnboundedSender<(String, Value)>,
    /// Wakes the status loop: a spec was applied or the pause changed.
    pub changed: Notify,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Shared {
    pub fn new(
        group: String,
        knobs: LakeSinkKnobs,
        generation: u64,
        events: mpsc::UnboundedSender<(String, Value)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            group,
            knobs: RwLock::new(knobs),
            generation: AtomicU64::new(generation),
            spec_error: Mutex::default(),
            upload_error: Mutex::default(),
            epochs: Mutex::default(),
            revoked: Mutex::default(),
            assigned: Mutex::default(),
            assignment_changed: AtomicBool::new(false),
            stats: Mutex::default(),
            open: Mutex::default(),
            queued: AtomicUsize::new(0),
            paused: AtomicBool::new(false),
            backpressure: AtomicBool::new(false),
            protocol: RwLock::new(String::new()),
            counters: Counters::default(),
            ready: AtomicBool::new(false),
            consumer: RwLock::new(None),
            events,
            changed: Notify::new(),
        })
    }

    pub fn knobs(&self) -> LakeSinkKnobs {
        self.knobs.read().expect("knobs lock").clone()
    }

    pub fn event(&self, kind: &str, details: Value) {
        let _ = self.events.send((kind.to_owned(), details));
    }

    pub fn epoch(&self, topic: &str, partition: i32) -> u64 {
        lock(&self.epochs)
            .get(&(topic.to_owned(), partition))
            .copied()
            .unwrap_or(0)
    }

    fn revoke(&self, topic: &str, partition: i32) {
        let key = (topic.to_owned(), partition);
        *lock(&self.epochs).entry(key.clone()).or_default() += 1;
        lock(&self.assigned).remove(&key);
        lock(&self.revoked).push(key);
    }

    fn take_revoked(&self) -> Vec<(String, i32)> {
        std::mem::take(&mut *lock(&self.revoked))
    }

    fn forget_assignment(&self) {
        let parts: Vec<(String, i32)> = lock(&self.assigned).iter().cloned().collect();
        for (t, p) in parts {
            self.revoke(&t, p);
        }
        self.take_revoked();
        lock(&self.stats).clear();
    }
}

fn parts(tpl: &TopicPartitionList) -> Vec<(String, i32)> {
    tpl.elements()
        .iter()
        .map(|e| (e.topic().to_owned(), e.partition()))
        .collect()
}

fn parts_json(p: &[(String, i32)]) -> Value {
    p.iter()
        .map(|(t, p)| json!({"topic": t, "partition": p}))
        .collect()
}

pub struct SinkCtx {
    shared: Arc<Shared>,
}

impl ClientContext for SinkCtx {
    fn stats(&self, s: Statistics) {
        let mut m = BTreeMap::new();
        for (t, topic) in s.topics {
            for (p, part) in topic.partitions {
                if p >= 0 && part.desired {
                    m.insert(
                        (t.clone(), p),
                        PartStats {
                            committed: part.committed_offset,
                            high: part.hi_offset,
                            position: part.app_offset,
                            lag: part.consumer_lag,
                        },
                    );
                }
            }
        }
        *lock(&self.shared.stats) = m;
    }
}

impl ConsumerContext for SinkCtx {
    fn pre_rebalance(&self, c: &BaseConsumer<Self>, r: &Rebalance<'_>) {
        if let Rebalance::Revoke(tpl) = r {
            let revoked = parts(tpl);
            for (t, p) in &revoked {
                self.shared.revoke(t, *p);
            }
            // Commit what was uploaded before the partitions move (DESIGN §7.1).
            let commit = match c.commit_consumer_state(CommitMode::Sync) {
                Ok(()) => "ok".to_owned(),
                Err(e) => e.to_string(),
            };
            self.shared.event(
                "revoked",
                json!({"partitions": parts_json(&revoked), "commit": commit}),
            );
        }
    }

    fn post_rebalance(&self, c: &BaseConsumer<Self>, r: &Rebalance<'_>) {
        match r {
            Rebalance::Assign(tpl) => {
                let assigned = parts(tpl);
                lock(&self.shared.assigned).extend(assigned.iter().cloned());
                self.shared.assignment_changed.store(true, Ordering::SeqCst);
                let protocol = match c.rebalance_protocol() {
                    rdkafka::consumer::RebalanceProtocol::Cooperative => "cooperative",
                    rdkafka::consumer::RebalanceProtocol::Eager => "eager",
                    rdkafka::consumer::RebalanceProtocol::None => "none",
                };
                self.shared.event(
                    "assigned",
                    json!({"partitions": parts_json(&assigned), "rebalance_protocol": protocol}),
                );
            }
            Rebalance::Error(e) => self
                .shared
                .event("rebalance-error", json!({"error": e.to_string()})),
            Rebalance::Revoke(_) => {}
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, _offsets: &TopicPartitionList) {
        match result {
            Ok(()) => {
                self.shared.counters.commits.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) if e.to_string().contains("No offset") => {}
            Err(e) => warn!(error = %e, "offset commit failed"),
        }
    }
}

struct Validators {
    trade: schemas::Validator,
    quote: schemas::Validator,
}

fn headers_of(m: &BorrowedMessage<'_>) -> Vec<(String, Vec<u8>)> {
    m.headers()
        .map(|h| {
            h.iter()
                .map(|h| (h.key.to_owned(), h.value.unwrap_or_default().to_vec()))
                .collect()
        })
        .unwrap_or_default()
}

/// The record's body: a valid trade or quote, or poison for the DLQ.
fn parse(v: &Validators, m: &BorrowedMessage<'_>) -> Body {
    let parsed = (|| -> Result<Body, String> {
        let bytes = m.payload().ok_or("no value")?;
        let value: Value = serde_json::from_slice(bytes).map_err(|e| format!("not JSON: {e}"))?;
        if m.topic() == topics::QUOTES {
            schemas::check(&v.quote, &value)?;
            Ok(Body::Quote(
                serde_json::from_value(value).map_err(|e| e.to_string())?,
            ))
        } else {
            schemas::check(&v.trade, &value)?;
            Ok(Body::Trade(
                serde_json::from_value(value).map_err(|e| e.to_string())?,
            ))
        }
    })();
    parsed.unwrap_or_else(|error| {
        Body::Poison(Poison {
            offset: m.offset(),
            key: m.key().map(<[u8]>::to_vec),
            payload: m.payload().map(<[u8]>::to_vec),
            headers: headers_of(m),
            error,
        })
    })
}

fn build(
    env: &KafkaEnv,
    shared: &Arc<Shared>,
    instance: &str,
    k: &LakeSinkKnobs,
) -> Result<Arc<SinkConsumer>> {
    let mut c = env.consumer(Some(&shared.group), true)?;
    // Static membership: a restart within the session timeout keeps the partitions.
    c.set("group.instance.id", instance)
        .set("group.protocol", k.group_protocol.as_str())
        .set("statistics.interval.ms", "5000")
        // librdkafka prefetches up to 64 MiB per consumer by default, and its bound counts
        // payload bytes and messages, not the buffers behind them: keep both and the fetches
        // small, next to the open batches, in 256 Mi (the auditor was OOMKilled at 4 MiB).
        .set("queued.max.messages.kbytes", "2048")
        .set("queued.min.messages", "5000")
        .set("fetch.max.bytes", "1048576")
        .set("max.partition.fetch.bytes", "262144");
    let protocol = match k.group_protocol {
        GroupProtocol::Classic => {
            c.set("partition.assignment.strategy", k.assignor.as_str())
                .set("session.timeout.ms", "45000");
            format!("classic/{}", k.assignor.as_str())
        }
        // The broker assigns; KIP-848 refuses the classic group settings.
        GroupProtocol::Consumer => "consumer".to_owned(),
    };
    let consumer: SinkConsumer = c
        .create_with_context(SinkCtx {
            shared: shared.clone(),
        })
        .context("creating the consumer")?;
    let mut subscribed = vec![topics::TRADES];
    if k.quotes {
        subscribed.push(topics::QUOTES);
    }
    consumer.subscribe(&subscribed).context("subscribing")?;
    *shared.protocol.write().expect("protocol lock") = protocol.clone();
    info!(group = %shared.group, protocol, topics = ?subscribed, "consumer subscribed");
    Ok(Arc::new(consumer))
}

/// Pause everything, keep polling while the upload worker drains, then commit.
fn drain_and_commit(c: &SinkConsumer, shared: &Shared, max: Duration) {
    if let Ok(tpl) = c.assignment() {
        let _ = c.pause(&tpl);
    }
    let deadline = Instant::now() + max;
    while shared.queued.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
        // A record fetched before the pause is not stored: it is replayed later.
        let _ = c.poll(Duration::from_millis(100));
    }
    match c.commit_consumer_state(CommitMode::Sync) {
        Ok(()) => info!("committed the uploaded offsets"),
        Err(e) => info!(error = %e, "final commit"),
    }
}

fn send(shared: &Shared, tx: &mpsc::UnboundedSender<Batch>, b: Batch) {
    shared.queued.fetch_add(1, Ordering::SeqCst);
    if tx.send(b).is_err() {
        shared.queued.fetch_sub(1, Ordering::SeqCst);
    }
}

fn drop_revoked(shared: &Shared, batcher: &mut Batcher) {
    for (t, p) in shared.take_revoked() {
        if let Some(n) = batcher.drop_partition(&t, p).filter(|n| *n > 0) {
            shared.event(
                "dropped",
                json!({"topic": t, "partition": p, "records": n, "reason": "revoked: the new owner replays them"}),
            );
        }
    }
}

pub struct Settings {
    pub instance: String,
    /// D5's negative control: close batches on wall-clock age instead of record time.
    pub rotate_wall_clock: bool,
}

/// The consumer thread; returns after `shutdown` is set and the queue drained.
pub fn run(
    env: KafkaEnv,
    settings: Settings,
    shared: Arc<Shared>,
    mut spec_rx: watch::Receiver<Arc<SpecView<LakeSinkSpec>>>,
    tx: mpsc::UnboundedSender<Batch>,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let validators = Validators {
        trade: schemas::validator("trade.v1")?,
        quote: schemas::validator("quote.v1")?,
    };
    let defaults = LakeSinkKnobs::default();
    let mut knobs = shared.knobs();
    let mut consumer = build(&env, &shared, &settings.instance, &knobs)?;
    *shared.consumer.write().expect("consumer lock") = Some(consumer.clone());
    shared.ready.store(true, Ordering::SeqCst);
    shared.event(
        "started",
        json!({"group": shared.group, "effective": knobs, "rotate_wall_clock": settings.rotate_wall_clock}),
    );
    let mut batcher = Batcher::default();
    let mut applied_pause: Option<bool> = None;
    let mut summary_at = Instant::now();
    let mut poll_errors = 0u64;
    while !shutdown.load(Ordering::SeqCst) {
        if spec_rx.has_changed().unwrap_or(false) {
            let view = spec_rx.borrow_and_update().clone();
            match defaults.apply(&view.spec) {
                Ok(next) => {
                    *lock(&shared.spec_error) = view.error.clone();
                    if next.consumer_changes(&knobs) {
                        let dropped = batcher.drop_all();
                        drain_and_commit(&consumer, &shared, Duration::from_secs(60));
                        *shared.consumer.write().expect("consumer lock") = None;
                        shared.forget_assignment();
                        drop(consumer);
                        consumer = match build(&env, &shared, &settings.instance, &next) {
                            Ok(c) => c,
                            Err(e) => {
                                error!("{e:#}");
                                *lock(&shared.spec_error) =
                                    Some(format!("rebuilding the consumer: {e:#}"));
                                build(&env, &shared, &settings.instance, &knobs)?
                            }
                        };
                        *shared.consumer.write().expect("consumer lock") = Some(consumer.clone());
                        applied_pause = None;
                        shared.event(
                            "consumer-rebuilt",
                            json!({"protocol": *shared.protocol.read().expect("protocol lock"),
                                   "quotes": next.quotes, "dropped_records": dropped}),
                        );
                    }
                    knobs = next;
                    *shared.knobs.write().expect("knobs lock") = knobs.clone();
                    shared.generation.store(view.generation, Ordering::SeqCst);
                    shared.event(
                        "spec-applied",
                        json!({"generation": view.generation, "effective": knobs}),
                    );
                    shared.changed.notify_one();
                }
                Err(e) => *lock(&shared.spec_error) = Some(e),
            }
        }
        drop_revoked(&shared, &mut batcher);

        let queued = shared.queued.load(Ordering::SeqCst);
        let backpressure = knobs.running && queued >= knobs.upload_queue as usize;
        let pause = !knobs.running || backpressure;
        let reassigned = shared.assignment_changed.swap(false, Ordering::SeqCst);
        if applied_pause != Some(pause) || reassigned {
            if let Ok(tpl) = consumer.assignment()
                && tpl.count() > 0
            {
                let r = if pause {
                    consumer.pause(&tpl)
                } else {
                    consumer.resume(&tpl)
                };
                if let Err(e) = r {
                    warn!(error = %e, pause, "pause/resume");
                }
            }
            if applied_pause != Some(pause) {
                let reason = if !knobs.running {
                    "spec"
                } else if backpressure {
                    "backpressure: the upload queue is full"
                } else {
                    "upload queue drained"
                };
                shared.event(
                    if pause { "paused" } else { "resumed" },
                    json!({"reason": reason, "queued": queued}),
                );
                shared.changed.notify_one();
            }
            applied_pause = Some(pause);
            shared.paused.store(pause, Ordering::SeqCst);
            shared.backpressure.store(backpressure, Ordering::SeqCst);
        }

        if settings.rotate_wall_clock {
            for b in batcher.close_aged(Instant::now()) {
                send(&shared, &tx, b);
            }
        }

        match consumer.poll(Duration::from_millis(200)) {
            None => {}
            Some(Err(e)) => {
                poll_errors += 1;
                if poll_errors.is_power_of_two() {
                    warn!(error = %e, count = poll_errors, "consumer error");
                }
            }
            Some(Ok(m)) => {
                // A revoke served inside this poll comes before the record.
                drop_revoked(&shared, &mut batcher);
                let body = parse(&validators, &m);
                let c = &shared.counters;
                match &body {
                    Body::Trade(_) => c.trades.fetch_add(1, Ordering::Relaxed),
                    Body::Quote(_) => c.quotes.fetch_add(1, Ordering::Relaxed),
                    Body::Poison(_) => c.poison.fetch_add(1, Ordering::Relaxed),
                };
                let rec = Record {
                    topic: m.topic().to_owned(),
                    partition: m.partition(),
                    offset: m.offset(),
                    timestamp_ms: m.timestamp().to_millis().unwrap_or(0),
                    body,
                };
                let limits = Limits {
                    max_records: knobs.max_records,
                    rotate_ms: i64::from(knobs.rotate_s) * 1000,
                    wall_clock: settings.rotate_wall_clock,
                };
                let epoch = shared.epoch(&rec.topic, rec.partition);
                if let Some(b) = batcher.push(rec, limits, epoch, Instant::now()) {
                    send(&shared, &tx, b);
                }
            }
        }
        if summary_at.elapsed() >= Duration::from_secs(1) {
            *lock(&shared.open) = batcher.summary();
            summary_at = Instant::now();
        }
    }
    let dropped = batcher.drop_all();
    shared.event("stopping", json!({"dropped_records": dropped}));
    drain_and_commit(&consumer, &shared, Duration::from_secs(20));
    *shared.consumer.write().expect("consumer lock") = None;
    Ok(())
}

/// A batch ready for upload.
struct Encoded {
    topic: String,
    partition: i32,
    first: i64,
    last: i64,
    records: u64,
    rows: usize,
    epoch: u64,
    /// (key, Parquet bytes)
    objects: Vec<(String, Vec<u8>)>,
    poison: Vec<Poison>,
}

fn encode(b: Batch, prefix: &str) -> Result<Encoded> {
    let rows = b.rows();
    let mut objects = Vec::with_capacity(b.groups.len());
    for ((sim_date, hour), group) in b.groups {
        let name = ObjectName {
            topic: b.topic.clone(),
            sim_date,
            hour,
            partition: b.partition,
            first: b.first,
            last: b.last,
        };
        let source = [
            ("ex11.writer", COMPONENT.to_owned()),
            ("ex11.topic", b.topic.clone()),
            ("ex11.partition", b.partition.to_string()),
            ("ex11.first_offset", b.first.to_string()),
            ("ex11.last_offset", b.last.to_string()),
        ];
        let bytes = rows::encode(&group.finish()?, &source)?;
        objects.push((name.key_under(prefix), bytes));
    }
    Ok(Encoded {
        topic: b.topic,
        partition: b.partition,
        first: b.first,
        last: b.last,
        records: b.records,
        rows,
        epoch: b.epoch,
        objects,
        poison: b.poison,
    })
}

pub struct Uploader {
    pub s3: aws_sdk_s3::Client,
    pub bucket: String,
    pub dlq: FutureProducer,
    /// `raw/`, or a replay's prefix below it.
    pub prefix: String,
    pub shared: Arc<Shared>,
}

impl Uploader {
    pub async fn run(self, mut rx: mpsc::UnboundedReceiver<Batch>) {
        while let Some(b) = rx.recv().await {
            self.handle(b).await;
            self.shared.queued.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn stale(&self, e: &Encoded) -> bool {
        if self.shared.epoch(&e.topic, e.partition) == e.epoch {
            return false;
        }
        self.shared
            .counters
            .dropped_batches
            .fetch_add(1, Ordering::Relaxed);
        self.shared.event(
            "dropped",
            json!({"topic": e.topic, "partition": e.partition, "first": e.first, "last": e.last,
                   "records": e.records, "reason": "revoked before upload: the new owner replays it"}),
        );
        true
    }

    async fn handle(&self, b: Batch) {
        let delay = self.shared.knobs().upload_delay_ms;
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(u64::from(delay))).await;
        }
        let enc = match tokio::task::block_in_place(|| encode(b, &self.prefix)) {
            Ok(e) => e,
            Err(e) => {
                // Committing later batches would skip this one's offsets: crash and replay.
                error!("encoding a batch failed, exiting: {e:#}");
                std::process::exit(2);
            }
        };
        let mut attempt = 0u32;
        let bytes = loop {
            if self.stale(&enc) {
                return;
            }
            match self.upload(&enc).await {
                Ok(bytes) => break bytes,
                Err(e) => {
                    attempt += 1;
                    let msg = format!(
                        "upload of {}/{} {}-{} failed (attempt {attempt}): {e:#}",
                        enc.topic, enc.partition, enc.first, enc.last
                    );
                    warn!("{msg}");
                    self.shared
                        .counters
                        .upload_errors
                        .fetch_add(1, Ordering::Relaxed);
                    if attempt == 1 || attempt.is_multiple_of(10) {
                        self.shared.event(
                            "upload-failed",
                            json!({"topic": enc.topic, "partition": enc.partition,
                                   "first": enc.first, "last": enc.last, "attempt": attempt,
                                   "error": format!("{e:#}")}),
                        );
                    }
                    *lock(&self.shared.upload_error) = Some(msg);
                    tokio::time::sleep(Duration::from_secs(u64::from(attempt.min(5)).pow(2))).await;
                }
            }
        };
        *lock(&self.shared.upload_error) = None;
        // At-least-once: the offset after the batch is stored only now.
        // rd_kafka_offset_store() stores offset + 1: pass the last offset covered.
        let next = enc.last + 1;
        let consumer = self.shared.consumer.read().expect("consumer lock").clone();
        let committed = match consumer {
            Some(c) => match c.store_offset(&enc.topic, enc.partition, enc.last) {
                Ok(()) => {
                    if let Err(e) = c.commit_consumer_state(CommitMode::Async) {
                        warn!(error = %e, "commit");
                    }
                    Some(next)
                }
                Err(e) => {
                    warn!(error = %e, topic = enc.topic, partition = enc.partition, "store_offset");
                    None
                }
            },
            None => None,
        };
        let c = &self.shared.counters;
        c.batches.fetch_add(1, Ordering::Relaxed);
        c.objects
            .fetch_add(enc.objects.len() as u64, Ordering::Relaxed);
        c.rows.fetch_add(enc.rows as u64, Ordering::Relaxed);
        c.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.shared.event(
            "uploaded",
            json!({"topic": enc.topic, "partition": enc.partition, "first": enc.first,
                   "last": enc.last, "records": enc.records, "rows": enc.rows, "bytes": bytes,
                   "objects": enc.objects.iter().map(|(k, _)| k).collect::<Vec<_>>(),
                   "dlq": enc.poison.len(), "committed": committed}),
        );
    }

    async fn upload(&self, enc: &Encoded) -> Result<u64> {
        let mut total = 0u64;
        for (key, bytes) in &enc.objects {
            self.s3
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .content_type("application/vnd.apache.parquet")
                .body(ByteStream::from(bytes.clone()))
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("PUT {key}: {}", DisplayErrorContext(&e)))?;
            total += bytes.len() as u64;
        }
        if self.prefix != ex11_common::lake::RAW_PREFIX {
            return Ok(total); // a replay: the original wrote its poison records to the DLQ
        }
        let dlq = topics::dlq(&enc.topic);
        for p in &enc.poison {
            let source = format!("{}/{}/{}", enc.topic, enc.partition, p.offset);
            let mut headers = OwnedHeaders::new_with_capacity(p.headers.len() + 3);
            for (k, v) in &p.headers {
                headers = headers.insert(Header {
                    key: k,
                    value: Some(v),
                });
            }
            for (k, v) in [
                ("ex11_error", p.error.as_str()),
                ("ex11_source", source.as_str()),
                ("ex11_failed_by", COMPONENT),
            ] {
                headers = headers.insert(Header {
                    key: k,
                    value: Some(v),
                });
            }
            let mut rec = FutureRecord::<Vec<u8>, Vec<u8>>::to(&dlq).headers(headers);
            if let Some(k) = &p.key {
                rec = rec.key(k);
            }
            if let Some(v) = &p.payload {
                rec = rec.payload(v);
            }
            self.dlq
                .send(rec, Duration::from_secs(30))
                .await
                .map_err(|(e, _)| anyhow::anyhow!("writing to {dlq}: {e}"))?;
        }
        Ok(total)
    }
}
