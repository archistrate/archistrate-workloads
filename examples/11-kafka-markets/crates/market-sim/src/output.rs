//! Where records go: stdout (JSON lines) or Kafka, with the delivery modes and
//! checkpoints of DESIGN §3.1:
//!
//! | delivery | checkpoint (status record) |
//! |---|---|
//! | at-most-once | written and acknowledged **before** the window's records are sent (acks=0) |
//! | at-least-once, idempotent | written **after** every record of the window is acknowledged |
//! | transactional | written **inside** the window's transaction |
//!
//! Status, day, instrument, run and timeline records use a separate reliable
//! producer (acks=all, idempotent), except the transactional checkpoint.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use ex11_common::cloudevents::{CloudEvent, ce_type};
use ex11_common::control::{KeyMode, Partitioner};
use ex11_common::events::{Instrument, LabEvent};
use ex11_common::kafka::{KafkaEnv, ProducerSettings};
use ex11_common::topics;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{ClientContext, Statistics};
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

use crate::stats::Stats;
use market_sim::market::Emission;
use market_sim::universe::InstrumentDef;

/// One record, fully rendered.
#[derive(Debug, Clone)]
pub struct OutRecord {
    pub topic: String,
    pub key: Option<Vec<u8>>,
    pub partition: Option<i32>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(&'static str, String)>,
    pub timestamp_ms: i64,
}

impl OutRecord {
    fn owned_headers(&self) -> OwnedHeaders {
        self.headers.iter().fold(
            OwnedHeaders::new_with_capacity(self.headers.len()),
            |h, (key, value)| {
                h.insert(Header {
                    key,
                    value: Some(value.as_bytes()),
                })
            },
        )
    }
}

/// How emissions become records.
#[derive(Debug, Clone)]
pub struct Render {
    pub source: String,
    pub key_mode: KeyMode,
    pub partitioner: Partitioner,
}

impl Render {
    pub fn new(source_prefix: &str, producer_id: &str) -> Self {
        Self {
            source: format!("{source_prefix}/market-sim/{producer_id}"),
            key_mode: KeyMode::SecurityId,
            partitioner: Partitioner::Murmur2Random,
        }
    }

    /// `ingest_time` is the wall clock now; it is also the record timestamp.
    pub fn emission(
        &self,
        e: &Emission,
        trades_topic: &str,
        quotes_topic: &str,
        defs: &[InstrumentDef],
        partitions: impl Fn(&str) -> Option<i32>,
        poison_n: u64,
    ) -> OutRecord {
        let now = Utc::now();
        let ingest = ex11_common::fmt_time(now);
        let (topic, entity, security_id, payload, event_id, event_time) = match e {
            Emission::Trade { event, .. } => {
                let mut t = event.clone();
                t.meta.ingest_time = ingest;
                let p = serde_json::to_vec(&t).expect("serialisable");
                (
                    trades_topic,
                    "trade",
                    t.security_id,
                    p,
                    t.meta.event_id,
                    t.meta.event_time,
                )
            }
            Emission::Quote { event, .. } => {
                let mut q = event.clone();
                q.meta.ingest_time = ingest;
                let p = serde_json::to_vec(&q).expect("serialisable");
                (
                    quotes_topic,
                    "quote",
                    q.security_id,
                    p,
                    q.meta.event_id,
                    q.meta.event_time,
                )
            }
            Emission::Poison {
                quote,
                bytes,
                index,
            } => {
                let topic = if *quote { quotes_topic } else { trades_topic };
                let entity = if *quote { "quote" } else { "trade" };
                let id = format!("{}:poison:{poison_n}", self.source);
                // Keyed like its instrument, so it lands in the same partition.
                (
                    topic,
                    entity,
                    defs[*index].security_id.clone(),
                    bytes.clone(),
                    id,
                    ingest.clone(),
                )
            }
        };
        let key = match self.key_mode {
            KeyMode::None => None,
            KeyMode::SecurityId => Some(security_id.into_bytes()),
        };
        let partition = match self.partitioner {
            Partitioner::Sector => {
                partitions(topic).map(|n| (defs[e.index()].sector as i32) % n.max(1))
            }
            Partitioner::Murmur2Random => None,
        };
        let schema = format!("{entity}.v1.json");
        let ty = ce_type("markets", entity, 1);
        let ce = CloudEvent {
            id: &event_id,
            source: &self.source,
            ty: &ty,
            time: &event_time,
            schema: &schema,
        };
        OutRecord {
            topic: topic.to_owned(),
            key,
            partition,
            payload: Some(payload),
            headers: ce.pairs(),
            timestamp_ms: now.timestamp_millis(),
        }
    }

    pub fn instrument(&self, i: &Instrument) -> OutRecord {
        let now = Utc::now();
        let mut i = i.clone();
        i.meta.ingest_time = ex11_common::fmt_time(now);
        let ty = ce_type("markets", "instrument", 1);
        let ce = CloudEvent {
            id: &i.meta.event_id,
            source: &self.source,
            ty: &ty,
            time: &i.meta.event_time,
            schema: "instrument.v1.json",
        };
        OutRecord {
            topic: topics::INSTRUMENTS.to_owned(),
            key: Some(i.security_id.clone().into_bytes()),
            partition: None,
            payload: Some(serde_json::to_vec(&i).expect("serialisable")),
            headers: ce.pairs(),
            timestamp_ms: now.timestamp_millis(),
        }
    }

    pub fn tombstone(&self, security_id: &str) -> OutRecord {
        OutRecord {
            topic: topics::INSTRUMENTS.to_owned(),
            key: Some(security_id.as_bytes().to_vec()),
            partition: None,
            payload: None,
            headers: Vec::new(),
            timestamp_ms: Utc::now().timestamp_millis(),
        }
    }
}

pub fn json_record(topic: &str, key: &str, value: Option<&impl serde::Serialize>) -> OutRecord {
    OutRecord {
        topic: topic.to_owned(),
        key: Some(key.as_bytes().to_vec()),
        partition: None,
        payload: value.map(|v| serde_json::to_vec(v).expect("serialisable")),
        headers: vec![("content-type", "application/json".to_owned())],
        timestamp_ms: Utc::now().timestamp_millis(),
    }
}

pub fn event_record(e: &LabEvent) -> OutRecord {
    json_record(
        topics::EVENTS,
        &format!("{}/{}", e.component, e.instance),
        Some(e),
    )
}

// ---------------------------------------------------------------- Kafka -----

/// The producers' context; a bounded run's collects librdkafka's statistics.
#[derive(Clone, Default)]
pub struct Ctx {
    pub run: Option<Arc<Mutex<RunStats>>>,
}
impl ClientContext for Ctx {
    fn stats(&self, s: Statistics) {
        if let Some(r) = &self.run {
            r.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .add(&s);
        }
    }
}

/// The sum of a counter that librdkafka keeps per broker. It forgets a broker, with its
/// counters, once the cluster's metadata doesn't list it any more: exactly the one that failed.
#[derive(Debug, Clone, Default)]
pub struct PerBroker {
    last: HashMap<String, u64>,
    pub total: u64,
}

impl PerBroker {
    fn add(&mut self, now: impl Iterator<Item = (String, u64)>) {
        let now: HashMap<String, u64> = now.collect();
        for (broker, n) in &now {
            let before = self.last.get(broker).copied().unwrap_or(0);
            // A broker that returned counts from 0 again.
            self.total += if *n < before { *n } else { n - before };
        }
        self.last = now;
    }
}

/// `statistics.interval.ms` windows of a run's producer, merged over its brokers.
#[derive(Debug, Clone, Default)]
pub struct RunStats {
    pub throttle_ms_max: u64,
    pub queue_ms_max: f64,
    pub sent_bytes: u64,
    pub request_timeouts: PerBroker,
    pub disconnects: PerBroker,
    /// (records, batches)
    batches: (f64, f64),
    queue: (f64, f64),
    rtt: (f64, f64),
}

impl RunStats {
    fn add(&mut self, s: &Statistics) {
        self.sent_bytes = s.tx_bytes.max(0) as u64;
        let brokers = || s.brokers.iter();
        self.request_timeouts
            .add(brokers().map(|(name, b)| (name.clone(), b.req_timeouts)));
        self.disconnects.add(
            brokers().map(|(name, b)| (name.clone(), b.disconnects.unwrap_or(0).max(0) as u64)),
        );
        for w in s.topics.values().map(|t| &t.batchcnt) {
            self.batches.0 += w.avg as f64 * w.cnt as f64;
            self.batches.1 += w.cnt as f64;
        }
        for b in s.brokers.values() {
            if let Some(w) = &b.throttle {
                self.throttle_ms_max = self.throttle_ms_max.max(w.max.max(0) as u64);
            }
            for (w, sum) in [(&b.int_latency, &mut self.queue), (&b.rtt, &mut self.rtt)] {
                if let Some(w) = w
                    && w.cnt > 0
                {
                    // Windows are in microseconds.
                    sum.0 += w.avg as f64 / 1000.0 * w.cnt as f64;
                    sum.1 += w.cnt as f64;
                }
            }
            if let Some(w) = &b.int_latency {
                self.queue_ms_max = self.queue_ms_max.max(w.max as f64 / 1000.0);
            }
        }
    }

    pub fn records_per_batch(&self) -> f64 {
        self.batches.0 / self.batches.1.max(1.0)
    }

    pub fn queue_ms_avg(&self) -> f64 {
        self.queue.0 / self.queue.1.max(1.0)
    }

    pub fn rtt_ms_avg(&self) -> f64 {
        self.rtt.0 / self.rtt.1.max(1.0)
    }
}

pub type Producer_ = FutureProducer<Ctx>;

fn producer(env: &KafkaEnv, s: &ProducerSettings) -> Result<Producer_> {
    let p: Producer_ = env
        .producer(s)?
        .create_with_context(Ctx::default())
        .context("creating a Kafka producer")?;
    if s.transactional_id.is_some() {
        tokio::task::block_in_place(|| {
            p.init_transactions(Timeout::After(Duration::from_secs(60)))
        })
        .context("init_transactions")?;
    }
    Ok(p)
}

/// The reliable producer for status, day, instrument, run and timeline records.
pub fn control_producer(env: &KafkaEnv) -> Result<Producer_> {
    producer(
        env,
        &ProducerSettings {
            acks: ex11_common::kafka::Acks::All,
            idempotence: true,
            linger_ms: 20,
            transactional_id: None,
        },
    )
}

/// Hand a record to librdkafka; `None` when its queue is full.
pub fn try_enqueue(
    p: &Producer_,
    r: &OutRecord,
) -> std::result::Result<Option<DeliveryFuture>, KafkaError> {
    let mut rec: FutureRecord<'_, Vec<u8>, Vec<u8>> = FutureRecord::to(&r.topic)
        .timestamp(r.timestamp_ms)
        .headers(r.owned_headers());
    if let Some(k) = &r.key {
        rec = rec.key(k);
    }
    if let Some(v) = &r.payload {
        rec = rec.payload(v);
    }
    if let Some(part) = r.partition {
        rec = rec.partition(part);
    }
    match p.send_result(rec) {
        Ok(f) => Ok(Some(f)),
        Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => Ok(None),
        Err((e, _)) => Err(e),
    }
}

/// Hand a record to librdkafka, waiting while its queue is full (backpressure).
pub async fn enqueue(
    p: &Producer_,
    r: &OutRecord,
) -> std::result::Result<DeliveryFuture, KafkaError> {
    loop {
        if let Some(f) = try_enqueue(p, r)? {
            return Ok(f);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Send and wait for the acknowledgement.
pub async fn deliver(p: &Producer_, r: &OutRecord) -> Result<()> {
    let f = enqueue(p, r).await?;
    match f.await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => Err(e.into()),
        Err(_) => anyhow::bail!("delivery cancelled"),
    }
}

/// Work for the checkpoint writer, in order.
enum Job {
    /// Await the window's deliveries, then write its status record.
    Window {
        futures: Vec<DeliveryFuture>,
        status: OutRecord,
    },
    /// Write a record now (status while idle, day, instruments, events) and optionally confirm.
    Write {
        record: OutRecord,
        ack: Option<oneshot::Sender<Result<()>>>,
    },
}

pub struct KafkaOut {
    env: KafkaEnv,
    settings: ProducerSettings,
    data: Producer_,
    ctl: Arc<Producer_>,
    jobs: mpsc::Sender<Job>,
    window_futures: Vec<DeliveryFuture>,
    buffered: Vec<OutRecord>,
    txn_open: bool,
    partitions: HashMap<String, i32>,
    stats: Arc<Stats>,
}

impl KafkaOut {
    pub async fn new(env: KafkaEnv, settings: ProducerSettings, stats: Arc<Stats>) -> Result<Self> {
        let ctl = Arc::new(control_producer(&env)?);
        let data = producer(&env, &settings)?;
        let (jobs, mut rx) = mpsc::channel::<Job>(1024);
        let writer = ctl.clone();
        let writer_stats = stats.clone();
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                match job {
                    Job::Window { futures, status } => {
                        for f in futures {
                            if !matches!(f.await, Ok(Ok(_))) {
                                writer_stats.delivery_errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        if let Err(e) = deliver(&writer, &status).await {
                            warn!(error = %e, "writing the checkpoint failed");
                        }
                    }
                    Job::Write { record, ack } => {
                        let r = deliver(&writer, &record).await;
                        if let Err(e) = &r {
                            warn!(error = %e, topic = %record.topic, "writing a control-plane record failed");
                        }
                        if let Some(a) = ack {
                            let _ = a.send(r);
                        }
                    }
                }
            }
        });
        let mut out = Self {
            env,
            settings,
            data,
            ctl,
            jobs,
            window_futures: Vec::new(),
            buffered: Vec::new(),
            txn_open: false,
            partitions: HashMap::new(),
            stats,
        };
        for t in [topics::TRADES, topics::QUOTES] {
            out.learn_partitions(t).await?;
        }
        Ok(out)
    }

    pub fn ctl(&self) -> Arc<Producer_> {
        self.ctl.clone()
    }

    pub fn settings(&self) -> &ProducerSettings {
        &self.settings
    }

    pub fn partitions(&self, topic: &str) -> Option<i32> {
        self.partitions.get(topic).copied()
    }

    async fn learn_partitions(&mut self, topic: &str) -> Result<()> {
        let n = partition_count(&self.ctl, topic).await?;
        self.partitions.insert(topic.to_owned(), n);
        Ok(())
    }

    /// Replace the data producer (delivery, acks or linger changed). Call between windows.
    pub async fn reconfigure(&mut self, settings: ProducerSettings) -> Result<()> {
        if settings == self.settings {
            return Ok(());
        }
        let old = std::mem::replace(&mut self.data, producer(&self.env, &settings)?);
        tokio::task::block_in_place(|| old.flush(Timeout::After(Duration::from_secs(30))))?;
        info!(?settings, "producer reconfigured");
        self.settings = settings;
        Ok(())
    }

    pub async fn send(&mut self, r: OutRecord) -> Result<()> {
        if self.settings.acks == ex11_common::kafka::Acks::Zero {
            self.buffered.push(r);
            return Ok(());
        }
        if self.settings.transactional_id.is_some() && !self.txn_open {
            self.data.begin_transaction()?;
            self.txn_open = true;
        }
        let f = enqueue(&self.data, &r).await?;
        self.window_futures.push(f);
        Ok(())
    }

    /// Close the delivery window with its checkpoint (`status` carries it).
    pub async fn end_window(&mut self, status: OutRecord) -> Result<()> {
        if self.settings.acks == ex11_common::kafka::Acks::Zero {
            // At most once: the checkpoint first, then the records.
            self.write(status, true).await?;
            for r in std::mem::take(&mut self.buffered) {
                // acks=0: nothing to wait for.
                drop(enqueue(&self.data, &r).await?);
            }
            return Ok(());
        }
        if self.settings.transactional_id.is_some() {
            if !self.txn_open {
                self.data.begin_transaction()?;
            }
            enqueue(&self.data, &status).await?;
            self.window_futures.clear();
            let p = &self.data;
            let res = tokio::task::block_in_place(|| {
                p.commit_transaction(Timeout::After(Duration::from_secs(60)))
            });
            self.txn_open = false;
            if let Err(e) = res {
                self.stats.delivery_errors.fetch_add(1, Ordering::Relaxed);
                let _ = tokio::task::block_in_place(|| {
                    p.abort_transaction(Timeout::After(Duration::from_secs(60)))
                });
                return Err(e).context("commit_transaction");
            }
            return Ok(());
        }
        let futures = std::mem::take(&mut self.window_futures);
        self.jobs
            .send(Job::Window { futures, status })
            .await
            .map_err(|_| anyhow::anyhow!("writer gone"))?;
        Ok(())
    }

    /// A control-plane record through the reliable producer, in order with the checkpoints.
    pub async fn write(&self, record: OutRecord, wait: bool) -> Result<()> {
        if wait {
            let (tx, rx) = oneshot::channel();
            self.jobs
                .send(Job::Write {
                    record,
                    ack: Some(tx),
                })
                .await
                .map_err(|_| anyhow::anyhow!("writer gone"))?;
            rx.await.map_err(|_| anyhow::anyhow!("writer gone"))?
        } else {
            self.jobs
                .send(Job::Write { record, ack: None })
                .await
                .map_err(|_| anyhow::anyhow!("writer gone"))
        }
    }

    pub async fn flush(&self) -> Result<()> {
        let (data, ctl) = (&self.data, &self.ctl);
        tokio::task::block_in_place(|| {
            data.flush(Timeout::After(Duration::from_secs(30)))?;
            ctl.flush(Timeout::After(Duration::from_secs(30)))
        })?;
        Ok(())
    }
}

/// Partition count of a topic (metadata request).
pub async fn partition_count(p: &Producer_, topic: &str) -> Result<i32> {
    let client = p.client();
    let md = tokio::task::block_in_place(|| {
        client.fetch_metadata(Some(topic), Timeout::After(Duration::from_secs(30)))
    })
    .with_context(|| format!("metadata of {topic}"))?;
    let t = md
        .topics()
        .first()
        .with_context(|| format!("no metadata for {topic}"))?;
    if let Some(e) = t.error() {
        anyhow::bail!("{topic}: {:?}", RDKafkaErrorCode::from(e));
    }
    Ok(i32::try_from(t.partitions().len())?)
}

// --------------------------------------------------------------- stdout -----

/// JSON lines: `{"topic", "partition", "key", "timestamp", "headers", "value"}`.
pub fn print(r: &OutRecord) {
    let value = match &r.payload {
        None => serde_json::Value::Null,
        Some(b) => serde_json::from_slice(b)
            .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(b).into())),
    };
    let headers: serde_json::Map<String, serde_json::Value> = r
        .headers
        .iter()
        .map(|(k, v)| ((*k).to_owned(), serde_json::Value::String(v.clone())))
        .collect();
    let line = serde_json::json!({
        "topic": r.topic,
        "partition": r.partition,
        "key": r.key.as_ref().map(|k| String::from_utf8_lossy(k).into_owned()),
        "timestamp": r.timestamp_ms,
        "headers": headers,
        "value": value,
    });
    println!("{line}");
}

#[cfg(test)]
mod tests {
    use super::PerBroker;

    #[test]
    fn a_forgotten_broker_keeps_its_count() {
        let mut c = PerBroker::default();
        let mut see = |now: &[(&str, u64)]| {
            c.add(now.iter().map(|(b, n)| ((*b).to_owned(), *n)));
            c.total
        };
        assert_eq!(see(&[("a", 0), ("b", 1)]), 1);
        assert_eq!(see(&[("a", 0), ("b", 3)]), 3);
        // b is fenced, then back with a new connection.
        assert_eq!(see(&[("a", 0)]), 3);
        assert_eq!(see(&[("a", 1), ("b", 1)]), 5);
    }
}
