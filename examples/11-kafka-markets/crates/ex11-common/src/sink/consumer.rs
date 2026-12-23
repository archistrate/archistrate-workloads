//! The consumer thread and the state it shares with the writer (DESIGN §7.1).
//!
//! * The consumer thread polls a `BaseConsumer` (every 200 ms even while paused,
//!   so the member never exceeds `max.poll.interval.ms`), applies the spec, cuts
//!   deterministic batches and hands closed ones to the writer (`writer.rs`).
//! * The writer writes a batch to the destination, then stores and commits the
//!   offset after the batch. One batch at a time, in order, so a partition's
//!   commits never skip a batch.
//! * Backpressure: when `queue` closed batches wait, the consumer thread
//!   pauses its partitions until the queue drains.
//! * A revoke drops the revoked partitions' open batches (the new owner replays
//!   them from the committed offset) and commits what was written; queued
//!   batches of a revoked partition are skipped (their epoch is stale).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::KafkaResult;
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::{ClientContext, Statistics, TopicPartitionList};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{error, info, warn};

use super::batch::{Batch, Batcher, Body, Event, Limits, Poison, Record, Rows};
use super::{Flow, SinkKnobs};
use crate::control::GroupProtocol;
use crate::kafka::KafkaEnv;
use crate::plane::SpecView;
use crate::{schemas, topics};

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
    pub rows: AtomicU64,
    pub bytes: AtomicU64,
    pub write_errors: AtomicU64,
    pub dropped_batches: AtomicU64,
    pub commits: AtomicU64,
    /// The destination's own counters (`Destination::COUNTS`).
    pub extra: Mutex<BTreeMap<&'static str, u64>>,
}

impl Counters {
    pub fn get(c: &AtomicU64) -> u64 {
        c.load(Ordering::Relaxed)
    }
}

pub type SinkConsumer = BaseConsumer<SinkCtx>;

/// The settings in force: what the framework needs of them, and all of them for the status.
#[derive(Debug, Clone)]
pub struct Effective {
    pub flow: Flow,
    pub json: Value,
}

impl Effective {
    pub fn of<K: SinkKnobs>(k: &K) -> Self {
        Self {
            flow: k.flow(),
            json: serde_json::to_value(k).unwrap_or_default(),
        }
    }
}

pub struct Shared {
    pub group: String,
    settings: RwLock<Effective>,
    pub generation: AtomicU64,
    pub spec_error: Mutex<Option<String>>,
    pub write_error: Mutex<Option<String>>,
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

pub(super) fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Shared {
    pub fn new(
        group: String,
        settings: Effective,
        generation: u64,
        events: mpsc::UnboundedSender<(String, Value)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            group,
            settings: RwLock::new(settings),
            generation: AtomicU64::new(generation),
            spec_error: Mutex::default(),
            write_error: Mutex::default(),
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

    pub fn settings(&self) -> Effective {
        self.settings.read().expect("settings lock").clone()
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
            // Commit what was written before the partitions move (DESIGN §7.1).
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
        if let Err(e) = result
            && !e.to_string().contains("No offset")
        {
            warn!(error = %e, "offset commit failed");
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
            Ok(Body::Event(Event::Quote(
                serde_json::from_value(value).map_err(|e| e.to_string())?,
            )))
        } else {
            schemas::check(&v.trade, &value)?;
            Ok(Body::Event(Event::Trade(
                serde_json::from_value(value).map_err(|e| e.to_string())?,
            )))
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
    flow: &Flow,
) -> Result<Arc<SinkConsumer>> {
    let mut c = env.consumer(Some(&shared.group), true)?;
    // Static membership: a restart within the session timeout keeps the partitions.
    c.set("group.instance.id", instance)
        .set("group.protocol", flow.group_protocol.as_str())
        .set("statistics.interval.ms", "5000")
        // librdkafka prefetches up to 64 MiB per consumer by default, and its bound counts
        // payload bytes and messages, not the buffers behind them: keep both and the fetches
        // small, next to the open batches (the auditor was OOMKilled at 4 MiB).
        .set("queued.max.messages.kbytes", "2048")
        .set("queued.min.messages", "5000")
        .set("fetch.max.bytes", "1048576")
        .set("max.partition.fetch.bytes", "262144");
    let protocol = match flow.group_protocol {
        GroupProtocol::Classic => {
            c.set("partition.assignment.strategy", flow.assignor.as_str())
                .set("session.timeout.ms", "45000");
            format!("classic/{}", flow.assignor.as_str())
        }
        // The broker assigns; KIP-848 refuses the classic group settings.
        GroupProtocol::Consumer => "consumer".to_owned(),
    };
    let consumer: SinkConsumer = c
        .create_with_context(SinkCtx {
            shared: shared.clone(),
        })
        .context("creating the consumer")?;
    consumer.subscribe(&flow.topics).context("subscribing")?;
    *shared.protocol.write().expect("protocol lock") = protocol.clone();
    info!(group = %shared.group, protocol, topics = ?flow.topics, "consumer subscribed");
    Ok(Arc::new(consumer))
}

/// Pause everything, keep polling while the writer drains, then commit.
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
        Ok(()) => info!("committed the written offsets"),
        Err(e) => info!(error = %e, "final commit"),
    }
}

fn send<R>(shared: &Shared, tx: &mpsc::UnboundedSender<Batch<R>>, b: Batch<R>) {
    shared.queued.fetch_add(1, Ordering::SeqCst);
    if tx.send(b).is_err() {
        shared.queued.fetch_sub(1, Ordering::SeqCst);
    }
}

fn drop_revoked<R: Rows>(shared: &Shared, batcher: &mut Batcher<R>) {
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
pub fn run<K: SinkKnobs, R: Rows>(
    env: KafkaEnv,
    settings: Settings,
    shared: Arc<Shared>,
    mut spec_rx: watch::Receiver<Arc<SpecView<K::Spec>>>,
    tx: mpsc::UnboundedSender<Batch<R>>,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let validators = Validators {
        trade: schemas::validator("trade.v1")?,
        quote: schemas::validator("quote.v1")?,
    };
    let defaults = K::default();
    let mut now = shared.settings();
    let mut consumer = build(&env, &shared, &settings.instance, &now.flow)?;
    *shared.consumer.write().expect("consumer lock") = Some(consumer.clone());
    shared.ready.store(true, Ordering::SeqCst);
    shared.event(
        "started",
        json!({"group": shared.group, "effective": now.json, "rotate_wall_clock": settings.rotate_wall_clock}),
    );
    let mut batcher = Batcher::<R>::default();
    let mut applied_pause: Option<bool> = None;
    let mut summary_at = Instant::now();
    let mut poll_errors = 0u64;
    while !shutdown.load(Ordering::SeqCst) {
        if spec_rx.has_changed().unwrap_or(false) {
            let view = spec_rx.borrow_and_update().clone();
            match defaults.apply(&view.spec) {
                Ok(knobs) => {
                    let next = Effective::of(&knobs);
                    *lock(&shared.spec_error) = view.error.clone();
                    if next.flow.consumer_changes(&now.flow) {
                        let dropped = batcher.drop_all();
                        drain_and_commit(&consumer, &shared, Duration::from_secs(60));
                        *shared.consumer.write().expect("consumer lock") = None;
                        shared.forget_assignment();
                        drop(consumer);
                        consumer = match build(&env, &shared, &settings.instance, &next.flow) {
                            Ok(c) => c,
                            Err(e) => {
                                error!("{e:#}");
                                *lock(&shared.spec_error) =
                                    Some(format!("rebuilding the consumer: {e:#}"));
                                build(&env, &shared, &settings.instance, &now.flow)?
                            }
                        };
                        *shared.consumer.write().expect("consumer lock") = Some(consumer.clone());
                        applied_pause = None;
                        shared.event(
                            "consumer-rebuilt",
                            json!({"protocol": *shared.protocol.read().expect("protocol lock"),
                                   "topics": next.flow.topics, "dropped_records": dropped}),
                        );
                    }
                    now = next;
                    *shared.settings.write().expect("settings lock") = now.clone();
                    shared.generation.store(view.generation, Ordering::SeqCst);
                    shared.event(
                        "spec-applied",
                        json!({"generation": view.generation, "effective": now.json}),
                    );
                    shared.changed.notify_one();
                }
                Err(e) => *lock(&shared.spec_error) = Some(e),
            }
        }
        drop_revoked(&shared, &mut batcher);

        let queued = shared.queued.load(Ordering::SeqCst);
        let backpressure = now.flow.running && queued >= now.flow.queue as usize;
        let pause = !now.flow.running || backpressure;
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
                let reason = if !now.flow.running {
                    "spec"
                } else if backpressure {
                    "backpressure: the write queue is full"
                } else {
                    "write queue drained"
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
                    Body::Event(Event::Trade(_)) => c.trades.fetch_add(1, Ordering::Relaxed),
                    Body::Event(Event::Quote(_)) => c.quotes.fetch_add(1, Ordering::Relaxed),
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
                    max_records: now.flow.max_records,
                    rotate_ms: i64::from(now.flow.rotate_s) * 1000,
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
