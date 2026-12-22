//! The consumer thread of a lab consumer and the state it shares with the
//! worker's async side (DESIGN §7.5).
//!
//! * Joins the group when its effective state is `running` or `paused`, leaves it
//!   (commit, `close()`) when it becomes `stopped`, and rebuilds the consumer when
//!   a group setting changes (a rebalance).
//! * Polls a batch (≈ 1 s of processing at the configured delay), processes it
//!   record by record (a sleep each), and commits by the strategy: `auto` stores
//!   each offset after processing and lets librdkafka commit every
//!   `auto_commit_ms`; `before` commits the batch first; `after` commits it last;
//!   `transactional` produces each record to `<topic>.out` and commits the
//!   offsets inside the transaction.
//! * A revoke during a batch's poll drops that batch's records of the revoked
//!   partitions (the new owner reads them from the committed offset); a revoke
//!   commits what was processed first (`auto`).
//! * `crashed` (or `crash_after` records): the process writes its last evidence
//!   and the crash marker to a file and exits 137 at once, without leaving or
//!   committing; the next worker publishes the file (see [`CrashFile`]).
//! * Every processed record extends a range per partition; the async side
//!   writes the ranges to the timeline each second (`processed`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use ex11_common::control::{
    CommitStrategy, ConsumerState, GroupProtocol, LabConsumerKnobs, LabConsumerSpec,
};
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::plane::SpecView;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::KafkaResult;
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{ClientContext, Offset, Statistics, TopicPartitionList};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{info, warn};

pub const COMPONENT: &str = "lab-consumer";

/// What the consumer thread hands to the async side, in order.
pub enum Out {
    /// A timeline event.
    Event(String, Value),
    /// Write everything queued so far, then answer (a graceful shutdown waits for it).
    Drain(tokio::sync::oneshot::Sender<()>),
}

/// A crash's evidence: the ranges processed since the last flush and the
/// `crashed` event, with their times. Writing them to Kafka before exiting took
/// ~100 ms, long enough for librdkafka's auto-commit timer to commit everything
/// processed (K.4b, found in the build: a crash showed no duplicates). So the
/// crash writes this file on the pod's emptyDir and exits at once; the next
/// worker publishes it and reports the crash marker (DESIGN §6: recorded before acting).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CrashFile {
    pub generation: u64,
    /// (kind, at, details), in timeline order.
    pub events: Vec<(String, String, Value)>,
}

impl CrashFile {
    pub fn path(instance: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("ex11-{instance}-crash.json"))
    }
}

/// One partition as librdkafka's statistics see it (−1 = unknown).
#[derive(Debug, Clone, Copy)]
pub struct PartStats {
    pub committed: i64,
    pub high: i64,
    pub position: i64,
    pub lag: i64,
}

/// Consecutive offsets one consumer session processed on a partition.
#[derive(Debug, Clone, PartialEq)]
pub struct Range {
    pub group: String,
    pub topic: String,
    pub partition: i32,
    /// The partition's assignment count in this process: a new one starts a new range.
    pub session: u64,
    pub first: i64,
    pub last: i64,
    pub records: u64,
}

/// The ranges since the last flush.
#[derive(Debug, Default)]
pub struct Ranges {
    open: BTreeMap<(String, i32), Range>,
    closed: Vec<Range>,
}

impl Ranges {
    /// A processed record. Within a session, a jump forward (a transaction marker,
    /// a compacted record) extends the range; anything else starts a new one.
    pub fn record(&mut self, group: &str, topic: &str, partition: i32, session: u64, offset: i64) {
        let key = (topic.to_owned(), partition);
        if let Some(r) = self.open.get_mut(&key) {
            if r.session == session && r.group == group && offset > r.last {
                r.last = offset;
                r.records += 1;
                return;
            }
            let done = self.open.remove(&key).expect("present");
            self.closed.push(done);
        }
        self.open.insert(
            key,
            Range {
                group: group.to_owned(),
                topic: topic.to_owned(),
                partition,
                session,
                first: offset,
                last: offset,
                records: 1,
            },
        );
    }

    /// Every range so far; the next record starts a new one (adjacent, not overlapping).
    pub fn take(&mut self) -> Vec<Range> {
        let mut out = std::mem::take(&mut self.closed);
        out.extend(std::mem::take(&mut self.open).into_values());
        out
    }
}

#[derive(Default)]
pub struct Counters {
    pub records: AtomicU64,
    pub commits: AtomicU64,
    pub commit_errors: AtomicU64,
    pub rebalances: AtomicU64,
    pub poll_errors: AtomicU64,
    pub produced: AtomicU64,
    pub transactions: AtomicU64,
    pub aborted: AtomicU64,
    pub joins: AtomicU64,
}

impl Counters {
    pub fn get(c: &AtomicU64) -> u64 {
        c.load(Ordering::Relaxed)
    }
}

pub struct Shared {
    pub instance: String,
    pub knobs: RwLock<LabConsumerKnobs>,
    pub generation: AtomicU64,
    pub spec_error: Mutex<Option<String>>,
    pub error: Mutex<Option<String>>,
    /// The generation whose crash this instance did (0: none).
    crashed_generation: AtomicU64,
    pub in_group: AtomicBool,
    pub paused: AtomicBool,
    pub protocol: RwLock<String>,
    pub assigned: Mutex<BTreeSet<(String, i32)>>,
    revoked: Mutex<BTreeSet<(String, i32)>>,
    assignment_changed: AtomicBool,
    sessions: Mutex<HashMap<(String, i32), u64>>,
    pub stats: Mutex<BTreeMap<(String, i32), PartStats>>,
    pub ranges: Mutex<Ranges>,
    /// Ranges the timeline task took and is still writing: a crash writes them to its file too.
    pub inflight: Mutex<BTreeMap<u64, Range>>,
    inflight_ids: AtomicU64,
    pub counters: Counters,
    pub ready: AtomicBool,
    out: mpsc::UnboundedSender<Out>,
    /// Wakes the status loop: a spec was applied, the membership or the pause changed.
    pub changed: Notify,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Shared {
    pub fn new(instance: &str, out: mpsc::UnboundedSender<Out>, crashed: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            instance: instance.to_owned(),
            knobs: RwLock::new(LabConsumerKnobs::default()),
            generation: AtomicU64::new(0),
            spec_error: Mutex::default(),
            error: Mutex::default(),
            crashed_generation: AtomicU64::new(crashed.map_or(0, |g| g + 1)),
            in_group: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            protocol: RwLock::new(String::new()),
            assigned: Mutex::default(),
            revoked: Mutex::default(),
            assignment_changed: AtomicBool::new(false),
            sessions: Mutex::default(),
            stats: Mutex::default(),
            ranges: Mutex::default(),
            inflight: Mutex::default(),
            inflight_ids: AtomicU64::new(0),
            counters: Counters::default(),
            ready: AtomicBool::new(false),
            out,
            changed: Notify::new(),
        })
    }

    pub fn knobs(&self) -> LabConsumerKnobs {
        self.knobs.read().expect("knobs lock").clone()
    }

    /// Take the ranges since the last flush into the in-flight list: (id, range).
    pub fn take_ranges(&self) -> Vec<(u64, Range)> {
        let ranges = lock(&self.ranges).take();
        let mut inflight = lock(&self.inflight);
        ranges
            .into_iter()
            .map(|r| {
                let id = self.inflight_ids.fetch_add(1, Ordering::Relaxed);
                inflight.insert(id, r.clone());
                (id, r)
            })
            .collect()
    }

    /// A range was written (or given up on).
    pub fn written(&self, id: u64) {
        lock(&self.inflight).remove(&id);
    }

    /// A graceful shutdown: the timeline task answers once everything queued is written.
    pub fn drain(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = self.out.send(Out::Drain(tx));
        rx
    }

    pub fn crashed_generation(&self) -> Option<u64> {
        self.crashed_generation
            .load(Ordering::SeqCst)
            .checked_sub(1)
    }

    pub fn spec_error(&self) -> Option<String> {
        lock(&self.spec_error).clone()
    }

    pub fn last_error(&self) -> Option<String> {
        lock(&self.error).clone()
    }

    fn set_error(&self, e: Option<String>) {
        *lock(&self.error) = e;
    }

    pub fn event(&self, kind: &str, details: Value) {
        let _ = self.out.send(Out::Event(kind.to_owned(), details));
    }

    /// `details` with the group (the analysis filters on it).
    fn group_event(&self, kind: &str, group: &str, mut details: Value) {
        details["group"] = json!(group);
        self.event(kind, details);
    }

    pub fn held(&self) -> Vec<(String, i32)> {
        lock(&self.assigned).iter().cloned().collect()
    }

    fn session(&self, topic: &str, partition: i32) -> u64 {
        lock(&self.sessions)
            .get(&(topic.to_owned(), partition))
            .copied()
            .unwrap_or(0)
    }

    fn take_revoked(&self) -> BTreeSet<(String, i32)> {
        std::mem::take(&mut *lock(&self.revoked))
    }

    fn forget_assignment(&self) {
        lock(&self.assigned).clear();
        lock(&self.revoked).clear();
        lock(&self.stats).clear();
    }
}

pub fn parts_json(p: &[(String, i32)]) -> Value {
    p.iter()
        .map(|(t, p)| json!({"topic": t, "partition": p}))
        .collect()
}

fn parts(tpl: &TopicPartitionList) -> Vec<(String, i32)> {
    tpl.elements()
        .iter()
        .map(|e| (e.topic().to_owned(), e.partition()))
        .collect()
}

fn offsets_json(tpl: &TopicPartitionList) -> Value {
    tpl.elements()
        .iter()
        .filter_map(|e| match e.offset() {
            Offset::Offset(o) => {
                Some(json!({"topic": e.topic(), "partition": e.partition(), "offset": o}))
            }
            _ => None,
        })
        .collect()
}

pub struct Ctx {
    shared: Arc<Shared>,
    group: String,
    commit: CommitStrategy,
}

impl ClientContext for Ctx {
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

impl ConsumerContext for Ctx {
    fn pre_rebalance(&self, c: &BaseConsumer<Self>, r: &Rebalance<'_>) {
        if let Rebalance::Revoke(tpl) = r {
            let revoked = parts(tpl);
            let lost = c.assignment_lost();
            {
                let mut a = lock(&self.shared.assigned);
                for k in &revoked {
                    a.remove(k);
                }
            }
            lock(&self.shared.revoked).extend(revoked.iter().cloned());
            self.shared
                .counters
                .rebalances
                .fetch_add(1, Ordering::Relaxed);
            // What was processed is committed before the partitions move (auto stores
            // offsets after processing; the other strategies commit per batch).
            let commit = if lost {
                "skipped: the assignment is lost".to_owned()
            } else if self.commit == CommitStrategy::Auto {
                match c.commit_consumer_state(CommitMode::Sync) {
                    Ok(()) => "ok".to_owned(),
                    Err(e) if e.to_string().contains("No offset") => "nothing stored".to_owned(),
                    Err(e) => e.to_string(),
                }
            } else {
                "per batch".to_owned()
            };
            self.shared.group_event(
                if lost { "lost" } else { "revoked" },
                &self.group,
                json!({"partitions": parts_json(&revoked), "commit": commit}),
            );
            self.shared.changed.notify_one();
        }
    }

    fn post_rebalance(&self, c: &BaseConsumer<Self>, r: &Rebalance<'_>) {
        match r {
            Rebalance::Assign(tpl) => {
                let assigned = parts(tpl);
                {
                    let mut sessions = lock(&self.shared.sessions);
                    for k in &assigned {
                        *sessions.entry(k.clone()).or_default() += 1;
                    }
                }
                lock(&self.shared.assigned).extend(assigned.iter().cloned());
                self.shared.assignment_changed.store(true, Ordering::SeqCst);
                self.shared
                    .counters
                    .rebalances
                    .fetch_add(1, Ordering::Relaxed);
                let protocol = match c.rebalance_protocol() {
                    rdkafka::consumer::RebalanceProtocol::Cooperative => "cooperative",
                    rdkafka::consumer::RebalanceProtocol::Eager => "eager",
                    rdkafka::consumer::RebalanceProtocol::None => "none",
                };
                let now_held = parts_json(&self.shared.held());
                self.shared.group_event(
                    "assigned",
                    &self.group,
                    json!({"partitions": parts_json(&assigned), "rebalance_protocol": protocol,
                           "assignment": now_held}),
                );
                self.shared.changed.notify_one();
            }
            Rebalance::Error(e) => self.shared.group_event(
                "rebalance-error",
                &self.group,
                json!({"error": e.to_string()}),
            ),
            Rebalance::Revoke(_) => {}
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        match result {
            Ok(()) => {
                self.shared.counters.commits.fetch_add(1, Ordering::Relaxed);
                let o = offsets_json(offsets);
                if o.as_array().is_some_and(|a| !a.is_empty()) {
                    self.shared.group_event(
                        "committed",
                        &self.group,
                        json!({"offsets": o, "commit": self.commit}),
                    );
                }
            }
            Err(e) if e.to_string().contains("No offset") => {}
            Err(e) => {
                self.shared
                    .counters
                    .commit_errors
                    .fetch_add(1, Ordering::Relaxed);
                self.shared.group_event(
                    "commit-error",
                    &self.group,
                    json!({"error": e.to_string(), "commit": self.commit}),
                );
            }
        }
    }
}

type LabConsumer = BaseConsumer<Ctx>;

/// A joined consumer, and the producer of `commit: transactional`.
struct Member {
    consumer: LabConsumer,
    producer: Option<BaseProducer>,
    knobs: LabConsumerKnobs,
}

fn join(env: &KafkaEnv, shared: &Arc<Shared>, k: &LabConsumerKnobs) -> Result<Member> {
    let transactional = k.commit == CommitStrategy::Transactional;
    let mut c = env.consumer(Some(&k.group), true)?;
    c.set("client.id", &shared.instance)
        .set("group.protocol", k.group_protocol.as_str())
        .set("statistics.interval.ms", "2000")
        .set("max.poll.interval.ms", k.max_poll_interval_ms.to_string())
        // Small fetches and prefetch: 8 instances share 64 Mi limits (K.4a: the auditor OOMKilled on librdkafka's defaults).
        .set("queued.max.messages.kbytes", "1024")
        .set("queued.min.messages", "1000")
        .set("fetch.max.bytes", "1048576")
        .set("max.partition.fetch.bytes", "262144");
    if k.commit == CommitStrategy::Auto {
        c.set("enable.auto.commit", "true")
            .set("auto.commit.interval.ms", k.auto_commit_ms.to_string());
    }
    if k.static_membership {
        c.set("group.instance.id", &shared.instance);
    }
    let protocol = match k.group_protocol {
        GroupProtocol::Classic => {
            let heartbeat = (k.session_timeout_ms / 3).min(3000);
            c.set("partition.assignment.strategy", k.assignor.as_str())
                .set("session.timeout.ms", k.session_timeout_ms.to_string())
                .set("heartbeat.interval.ms", heartbeat.to_string());
            format!("classic/{}", k.assignor.as_str())
        }
        // The broker assigns and owns the session timeout; librdkafka refuses the classic settings.
        GroupProtocol::Consumer => "consumer".to_owned(),
    };
    let producer = if transactional {
        let p: BaseProducer = env
            .producer(&ProducerSettings {
                acks: Acks::All,
                idempotence: true,
                linger_ms: 20,
                transactional_id: Some(format!("ex11.lab-consumer.{}", shared.instance)),
            })?
            .set("client.id", format!("{}-txn", shared.instance))
            .create()
            .context("creating the transactional producer")?;
        p.init_transactions(Timeout::After(Duration::from_secs(60)))
            .context("init_transactions")?;
        Some(p)
    } else {
        None
    };
    let consumer: LabConsumer = c
        .create_with_context(Ctx {
            shared: shared.clone(),
            group: k.group.clone(),
            commit: k.commit,
        })
        .context("creating the consumer")?;
    consumer
        .subscribe(&[&k.topic])
        .with_context(|| format!("subscribing to {}", k.topic))?;
    *shared.protocol.write().expect("protocol lock") = protocol.clone();
    shared.in_group.store(true, Ordering::SeqCst);
    shared.counters.joins.fetch_add(1, Ordering::Relaxed);
    info!(group = %k.group, topic = %k.topic, protocol, commit = ?k.commit, static_membership = k.static_membership, "joined");
    shared.group_event(
        "joined",
        &k.group,
        json!({"topic": k.topic, "protocol": protocol, "commit": k.commit,
               "static_membership": k.static_membership, "processing_delay_ms": k.processing_delay_ms,
               "session_timeout_ms": k.session_timeout_ms, "max_poll_interval_ms": k.max_poll_interval_ms}),
    );
    Ok(Member {
        consumer,
        producer,
        knobs: k.clone(),
    })
}

/// Commit what was processed and `close()`: the member leaves (a static member
/// doesn't: its partitions wait for the session timeout).
fn leave(shared: &Arc<Shared>, m: Member, kind: &str, reason: &str) {
    let held = shared.held();
    let commit = if m.knobs.commit == CommitStrategy::Auto {
        match m.consumer.commit_consumer_state(CommitMode::Sync) {
            Ok(()) => "ok".to_owned(),
            Err(e) if e.to_string().contains("No offset") => "nothing stored".to_owned(),
            Err(e) => e.to_string(),
        }
    } else {
        "per batch".to_owned()
    };
    shared.group_event(
        kind,
        &m.knobs.group,
        json!({"partitions": parts_json(&held), "commit": commit, "reason": reason,
               "static_membership": m.knobs.static_membership}),
    );
    // Drop closes the consumer: revoke callbacks, then LeaveGroup (dynamic members).
    drop(m);
    shared.in_group.store(false, Ordering::SeqCst);
    shared.paused.store(false, Ordering::SeqCst);
    shared.forget_assignment();
    *shared.protocol.write().expect("protocol lock") = String::new();
    shared.changed.notify_one();
}

/// Write the crash's evidence to its file and exit 137: no LeaveGroup, no commit.
fn crash(
    shared: &Arc<Shared>,
    k: &LabConsumerKnobs,
    generation: u64,
    reason: &str,
    since_join: u64,
) -> ! {
    let at = ex11_common::now();
    // Ranges the timeline task may not have written yet, then the ones since its last flush.
    // A range written meanwhile is written again: the analysis drops identical ranges.
    let mut ranges: Vec<Range> = lock(&shared.inflight).values().cloned().collect();
    ranges.extend(lock(&shared.ranges).take());
    let mut events: Vec<(String, String, Value)> = ranges
        .into_iter()
        .map(|r| {
            (
                "processed".to_owned(),
                at.clone(),
                json!({"group": r.group, "topic": r.topic, "partition": r.partition,
                       "first": r.first, "last": r.last, "records": r.records, "session": r.session}),
            )
        })
        .collect();
    events.push((
        "crashed".to_owned(),
        at,
        json!({"group": k.group, "partitions": parts_json(&shared.held()),
            "reason": reason, "records_since_join": since_join, "commit": k.commit,
            "static_membership": k.static_membership, "generation": generation}),
    ));
    let file = CrashFile { generation, events };
    let path = CrashFile::path(&shared.instance);
    let tmp = path.with_extension("tmp");
    let written = serde_json::to_vec(&file)
        .map_err(std::io::Error::other)
        .and_then(|b| std::fs::write(&tmp, b))
        .and_then(|()| std::fs::rename(&tmp, &path));
    if let Err(e) = written {
        warn!(error = %e, path = %path.display(), "the crash evidence was not written");
    }
    warn!(
        generation,
        reason, "crashing as asked (exit 137, without leaving the group)"
    );
    std::process::exit(137);
}

/// How long a fatally failed consumer waits before it joins again.
const FATAL_PAUSE: Duration = Duration::from_secs(5);

/// Records per batch: about one second of processing at `delay_ms` per record.
pub fn batch_size(delay_ms: u32) -> usize {
    if delay_ms == 0 {
        500
    } else {
        (1000 / delay_ms as usize).clamp(1, 500)
    }
}

/// The offsets after `batch`'s last record per partition (what a commit stores).
fn next_offsets(batch: &[OwnedMessage]) -> Result<TopicPartitionList> {
    let mut last: BTreeMap<(String, i32), i64> = BTreeMap::new();
    for m in batch {
        let e = last
            .entry((m.topic().to_owned(), m.partition()))
            .or_insert(m.offset());
        *e = (*e).max(m.offset());
    }
    let mut tpl = TopicPartitionList::new();
    for ((t, p), o) in last {
        tpl.add_partition_offset(&t, p, Offset::Offset(o + 1))?;
    }
    Ok(tpl)
}

struct Loop {
    env: KafkaEnv,
    shared: Arc<Shared>,
    member: Option<Member>,
    knobs: LabConsumerKnobs,
    generation: u64,
    applied_pause: Option<bool>,
    /// Records processed since joining or since the last spec change (`crash_after`).
    since_join: u64,
    /// A fatal consumer error: the consumer is closed and the instance rejoins after a pause.
    fatal: Option<String>,
}

impl Loop {
    fn crashed_here(&self) -> bool {
        self.shared.crashed_generation() == Some(self.generation)
    }

    fn apply(&mut self, views: &[SpecView<LabConsumerSpec>]) {
        let generation = views.iter().map(|v| v.generation).max().unwrap_or(0);
        let merged = views[0].spec.overlay(&views[1].spec);
        let invalid = views.iter().find_map(|v| v.error.clone());
        let next = match LabConsumerKnobs::default().apply(&merged) {
            Ok(n) => n,
            Err(e) => {
                warn!(error = %e, "the spec is not applicable: keeping the last one");
                *lock(&self.shared.spec_error) = Some(e);
                self.shared.changed.notify_one();
                return;
            }
        };
        *lock(&self.shared.spec_error) = invalid;
        // A crash marker only holds while its generation is the current one: once the spec
        // moved on, a later write that lands on the same number (after compaction lowered
        // the keys' generations) must not look like a crash already done.
        if self
            .shared
            .crashed_generation()
            .is_some_and(|c| c != generation)
        {
            self.shared.crashed_generation.store(0, Ordering::SeqCst);
        }
        let changed_generation = generation != self.generation;
        self.generation = generation;
        if changed_generation {
            self.since_join = 0;
        }
        let crashed_here = self.crashed_here();
        if next.state == ConsumerState::Crashed && self.member.is_some() && !crashed_here {
            self.set_knobs(next.clone(), generation);
            crash(
                &self.shared,
                &next,
                generation,
                "state crashed",
                self.since_join,
            );
        }
        let want =
            matches!(next.state, ConsumerState::Running | ConsumerState::Paused) && !crashed_here;
        if let Some(m) = self.member.take() {
            if !want {
                leave(&self.shared, m, "stopped", next.state.as_str());
            } else if next.consumer_changes(&m.knobs) {
                leave(
                    &self.shared,
                    m,
                    "leaving",
                    "a group setting changed: rebuilding the consumer",
                );
            } else {
                self.member = Some(m);
            }
        }
        self.set_knobs(next.clone(), generation);
        if want && self.member.is_none() {
            match join(&self.env, &self.shared, &next) {
                Ok(m) => {
                    self.member = Some(m);
                    self.since_join = 0;
                    self.applied_pause = None;
                    self.shared.set_error(None);
                }
                Err(e) => {
                    warn!("{e:#}");
                    self.shared.set_error(Some(format!("joining: {e:#}")));
                    self.shared.event(
                        "join-error",
                        json!({"group": next.group, "error": format!("{e:#}")}),
                    );
                }
            }
        }
        self.shared.changed.notify_one();
    }

    fn set_knobs(&mut self, next: LabConsumerKnobs, generation: u64) {
        self.shared.generation.store(generation, Ordering::SeqCst);
        self.shared.event(
            "spec-applied",
            json!({"generation": generation, "effective": next, "group": next.group}),
        );
        *self.shared.knobs.write().expect("knobs lock") = next.clone();
        self.knobs = next;
    }

    /// Pause or resume the assignment when the spec or the assignment changed.
    fn pause_state(&mut self) {
        let Some(m) = &self.member else { return };
        let pause = self.knobs.state == ConsumerState::Paused;
        let was = self.applied_pause;
        let reassigned = self.shared.assignment_changed.swap(false, Ordering::SeqCst);
        if was == Some(pause) && !reassigned {
            return;
        }
        if let Ok(tpl) = m.consumer.assignment()
            && tpl.count() > 0
        {
            let r = if pause {
                m.consumer.pause(&tpl)
            } else {
                m.consumer.resume(&tpl)
            };
            if let Err(e) = r {
                warn!(error = %e, pause, "pause/resume");
            }
        }
        // `paused` when it pauses; `resumed` only after a pause.
        if was != Some(pause) && (pause || was == Some(true)) {
            self.shared.group_event(
                if pause { "paused" } else { "resumed" },
                &m.knobs.group,
                json!({"partitions": parts_json(&self.shared.held())}),
            );
        }
        self.applied_pause = Some(pause);
        self.shared.paused.store(pause, Ordering::SeqCst);
        self.shared.changed.notify_one();
    }

    /// Poll a batch; records of partitions revoked meanwhile are dropped.
    fn collect(&mut self) -> Vec<OwnedMessage> {
        let Some(m) = &self.member else {
            return vec![];
        };
        let max = self.knobs.max_poll_records.map_or_else(
            || batch_size(self.knobs.processing_delay_ms),
            |n| n as usize,
        );
        let mut batch = Vec::new();
        let mut timeout = Duration::from_millis(200);
        while batch.len() < max {
            match m.consumer.poll(timeout) {
                None => break,
                Some(Ok(msg)) => batch.push(msg.detach()),
                Some(Err(e)) => {
                    if matches!(e, rdkafka::error::KafkaError::MessageConsumptionFatal(_)) {
                        self.fatal = Some(e.to_string());
                    }
                    let n = self
                        .shared
                        .counters
                        .poll_errors
                        .fetch_add(1, Ordering::Relaxed)
                        + 1;
                    if n.is_power_of_two() {
                        warn!(error = %e, count = n, "consumer error");
                    }
                    self.shared.group_event(
                        "poll-error",
                        &m.knobs.group,
                        json!({"error": e.to_string(), "count": n}),
                    );
                    break;
                }
            }
            timeout = Duration::ZERO;
        }
        let revoked = self.shared.take_revoked();
        if !revoked.is_empty() {
            let before = batch.len();
            batch.retain(|r| !revoked.contains(&(r.topic().to_owned(), r.partition())));
            if batch.len() < before {
                self.shared.group_event(
                    "dropped",
                    &m.knobs.group,
                    json!({"records": before - batch.len(), "reason": "revoked during the poll: the new owner reads them from the committed offset"}),
                );
            }
        }
        if self.knobs.state == ConsumerState::Paused {
            // Fetched before the pause: not processed, not stored, so read again after the resume.
            batch.clear();
        }
        batch
    }

    fn commit(&self, m: &Member, batch: &[OwnedMessage], when: &str) {
        let tpl = match next_offsets(batch) {
            Ok(t) => t,
            Err(e) => {
                warn!(error = %e, "commit offsets");
                return;
            }
        };
        // The commit callback writes the `committed` event (or `commit-error`).
        if let Err(e) = m.consumer.commit(&tpl, CommitMode::Sync) {
            warn!(error = %e, when, "commit");
            // The callback doesn't run for a refused synchronous commit (B7: an evicted member's).
            self.shared
                .counters
                .commit_errors
                .fetch_add(1, Ordering::Relaxed);
            self.shared.group_event(
                "commit-error",
                &m.knobs.group,
                json!({"error": e.to_string(), "commit": m.knobs.commit, "offsets": offsets_json(&tpl)}),
            );
        }
    }

    fn process(&mut self, batch: Vec<OwnedMessage>) -> Result<()> {
        let Some(m) = self.member.take() else {
            return Ok(());
        };
        let k = m.knobs.clone();
        if k.commit == CommitStrategy::Before {
            self.commit(&m, &batch, "before");
        }
        let out = k.output_topic();
        if let Some(p) = &m.producer {
            p.begin_transaction().context("begin_transaction")?;
        }
        let delay = Duration::from_millis(u64::from(k.processing_delay_ms));
        let mut done = 0usize;
        for rec in &batch {
            if !delay.is_zero() {
                std::thread::sleep(delay);
            }
            if let Some(p) = &m.producer {
                let mut r = BaseRecord::<[u8], [u8]>::to(&out);
                if let Some(key) = rec.key() {
                    r = r.key(key);
                }
                if let Some(v) = rec.payload() {
                    r = r.payload(v);
                }
                let mut r = Some(r);
                while let Some(record) = r.take() {
                    if let Err((e, back)) = p.send(record) {
                        if e.rdkafka_error_code()
                            == Some(rdkafka::types::RDKafkaErrorCode::QueueFull)
                        {
                            p.poll(Duration::from_millis(50));
                            r = Some(back);
                        } else {
                            return Err(anyhow::anyhow!("producing to {out}: {e}"));
                        }
                    }
                }
                p.poll(Duration::ZERO);
                self.shared
                    .counters
                    .produced
                    .fetch_add(1, Ordering::Relaxed);
            }
            let session = self.shared.session(rec.topic(), rec.partition());
            lock(&self.shared.ranges).record(
                &k.group,
                rec.topic(),
                rec.partition(),
                session,
                rec.offset(),
            );
            self.shared.counters.records.fetch_add(1, Ordering::Relaxed);
            if k.commit == CommitStrategy::Auto
                && let Err(e) = m
                    .consumer
                    .store_offset(rec.topic(), rec.partition(), rec.offset())
            {
                warn!(error = %e, "store_offset");
            }
            done += 1;
            self.since_join += 1;
            if k.crash_after.is_some_and(|n| self.since_join >= n) && !self.crashed_here() {
                crash(
                    &self.shared,
                    &k,
                    self.generation,
                    "crash_after",
                    self.since_join,
                );
            }
        }
        if k.commit == CommitStrategy::After {
            self.commit(&m, &batch[..done], "after");
        }
        if let Some(p) = &m.producer {
            let tpl = next_offsets(&batch)?;
            let cgm = m
                .consumer
                .group_metadata()
                .context("the consumer's group metadata")?;
            let committed = p
                .send_offsets_to_transaction(&tpl, &cgm, Timeout::After(Duration::from_secs(30)))
                .and_then(|()| p.commit_transaction(Timeout::After(Duration::from_secs(30))));
            match committed {
                Ok(()) => {
                    self.shared
                        .counters
                        .transactions
                        .fetch_add(1, Ordering::Relaxed);
                    self.shared.counters.commits.fetch_add(1, Ordering::Relaxed);
                    self.shared.group_event(
                        "committed",
                        &k.group,
                        json!({"offsets": offsets_json(&tpl), "commit": k.commit, "produced_to": out}),
                    );
                }
                Err(e) => {
                    self.shared.counters.aborted.fetch_add(1, Ordering::Relaxed);
                    let _ = p.abort_transaction(Timeout::After(Duration::from_secs(30)));
                    self.shared.group_event(
                        "commit-error",
                        &k.group,
                        json!({"error": e.to_string(), "commit": k.commit,
                               "action": "aborted; the consumer is rebuilt and reads again from the committed offsets"}),
                    );
                    leave(&self.shared, m, "leaving", "the transaction failed");
                    self.member = Some(join(&self.env, &self.shared, &k)?);
                    self.applied_pause = None;
                    return Ok(());
                }
            }
        }
        self.member = Some(m);
        Ok(())
    }
}

/// The consumer thread; returns after `shutdown` is set (the member leaves).
pub fn run(
    env: KafkaEnv,
    shared: Arc<Shared>,
    mut spec_rx: watch::Receiver<Arc<Vec<SpecView<LabConsumerSpec>>>>,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let mut l = Loop {
        env,
        shared: shared.clone(),
        member: None,
        knobs: LabConsumerKnobs::default(),
        generation: 0,
        applied_pause: None,
        since_join: 0,
        fatal: None,
    };
    let first = spec_rx.borrow_and_update().clone();
    l.apply(&first);
    shared.ready.store(true, Ordering::SeqCst);
    shared.event(
        "started",
        json!({"generation": l.generation, "effective": l.knobs, "crashed_generation": shared.crashed_generation()}),
    );
    while !shutdown.load(Ordering::SeqCst) {
        if spec_rx.has_changed().unwrap_or(false) {
            let views = spec_rx.borrow_and_update().clone();
            l.apply(&views);
        }
        if l.member.is_none() {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        if let Some(error) = l.fatal.take() {
            // librdkafka's consumer is unusable after a fatal error (e.g. KIP-848's
            // UNRELEASED_INSTANCE_ID: a static member back before its old session expired).
            shared.set_error(Some(format!(
                "{error}: rejoining in {}s",
                FATAL_PAUSE.as_secs()
            )));
            if let Some(m) = l.member.take() {
                leave(
                    &shared,
                    m,
                    "leaving",
                    &format!("fatal consumer error: {error}"),
                );
            }
            std::thread::sleep(FATAL_PAUSE);
            if !shutdown.load(Ordering::SeqCst) && !spec_rx.has_changed().unwrap_or(false) {
                match join(&l.env, &shared, &l.knobs) {
                    Ok(m) => {
                        l.member = Some(m);
                        l.applied_pause = None;
                        shared.set_error(None);
                    }
                    Err(e) => shared.set_error(Some(format!("rejoining: {e:#}"))),
                }
            } else {
                // The spec changed meanwhile: apply it (it decides whether to join).
                let views = spec_rx.borrow_and_update().clone();
                l.apply(&views);
            }
            continue;
        }
        l.pause_state();
        let batch = l.collect();
        if batch.is_empty() {
            continue;
        }
        if let Err(e) = l.process(batch) {
            warn!("{e:#}");
            shared.set_error(Some(format!("{e:#}")));
            if let Some(m) = l.member.take() {
                leave(&shared, m, "leaving", "processing failed: rejoining");
            }
            std::thread::sleep(Duration::from_secs(2));
            l.member = join(&l.env, &shared, &l.knobs).ok();
            l.applied_pause = None;
        }
    }
    if let Some(m) = l.member.take() {
        leave(&shared, m, "stopped", "shutdown");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_extend_within_a_session_and_split_otherwise() {
        let mut r = Ranges::default();
        for o in [10, 11, 12, 15] {
            r.record("g", "t", 0, 1, o);
        }
        r.record("g", "t", 1, 1, 5);
        // A new session (re-assigned) starts a new range, even at the same offset.
        r.record("g", "t", 0, 2, 13);
        let mut got = r.take();
        got.sort_by_key(|x| (x.partition, x.session));
        let spans: Vec<_> = got
            .iter()
            .map(|x| (x.partition, x.session, x.first, x.last, x.records))
            .collect();
        assert_eq!(
            spans,
            [(0, 1, 10, 15, 4), (0, 2, 13, 13, 1), (1, 1, 5, 5, 1)]
        );
        // After a flush the next record starts a fresh, adjacent range.
        r.record("g", "t", 0, 2, 14);
        assert_eq!(r.take()[0].first, 14);
        assert!(r.take().is_empty());
    }

    #[test]
    fn a_batch_is_about_a_second_of_processing() {
        assert_eq!(batch_size(0), 500);
        assert_eq!(batch_size(2), 500);
        assert_eq!(batch_size(20), 50);
        assert_eq!(batch_size(5000), 1);
    }
}
