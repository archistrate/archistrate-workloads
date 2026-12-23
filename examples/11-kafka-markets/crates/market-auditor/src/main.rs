//! `market-auditor`: a `read_committed` reader of trades, quotes and bars that
//! checks per-key `seq` for gaps, duplicates and reordering, checks bar
//! invariants and measures end-to-end latency (DESIGN §7.2).
//!
//! Stateless by design: it reads by `assign` (no group, nothing committed) from
//! the start of the current simulated day, found as the record time of that
//! day's first instrument record, through `offsetsForTimes`. The retained log is
//! its state store. The Lab area (key `auditor`) pauses it and resets its view.
//! `/report` serves the view as JSON (verify.sh, the console, experiments);
//! `/metrics` the Prometheus series.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_INSTANCE` | the state key (default `market-auditor-0`) |
//! | `EX11_HTTP_ADDR` | `/healthz`, `/readyz`, `/metrics`, `/report` (off when empty) |
//! | `EX11_KAFKA_*`, `EX11_OIDC_*` | Kafka (`ex11_common::kafka`); identity `auditor` |

mod audit;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use ex11_common::control::{
    AuditorKnobs, AuditorSpec, ConsumerStatus, PartitionStatus, Phase, Rates, Status,
};
use ex11_common::kafka::KafkaEnv;
use ex11_common::plane::{self, Reporter, SpecView};
use ex11_common::topics;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::message::Message;
use rdkafka::{ClientContext, Offset, Statistics, TopicPartitionList};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, watch};
use tracing::{error, info, warn};

use crate::audit::{Audit, BarCheck, Sequenced, ViewStart, tp};

const COMPONENT: &str = "auditor";
const AUDITED: [&str; 3] = [topics::TRADES, topics::QUOTES, topics::BARS_1M];
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Audits the 11-kafka-markets topics: gaps, duplicates, reordering, bars, latency"
)]
struct Cli {
    #[arg(long, env = "EX11_INSTANCE", default_value = "market-auditor-0")]
    instance: String,
    #[arg(long, env = "EX11_HTTP_ADDR", default_value = "")]
    http: String,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Shared {
    audit: Mutex<Audit>,
    knobs: RwLock<AuditorKnobs>,
    generation: AtomicU64,
    spec_error: Mutex<Option<String>>,
    ready: AtomicBool,
    paused: AtomicBool,
    /// (topic, partition) → (high watermark, position) from librdkafka's statistics.
    stats: Mutex<BTreeMap<(String, i32), (i64, i64)>>,
    assigned: Mutex<Vec<(String, i32)>>,
    view_since: Mutex<String>,
    events: mpsc::UnboundedSender<(String, Value)>,
    changed: Notify,
}

impl Shared {
    fn knobs(&self) -> AuditorKnobs {
        self.knobs.read().expect("knobs lock").clone()
    }

    fn event(&self, kind: &str, details: Value) {
        let _ = self.events.send((kind.to_owned(), details));
    }
}

struct Ctx {
    shared: Arc<Shared>,
}

impl ClientContext for Ctx {
    fn stats(&self, s: Statistics) {
        let mut m = BTreeMap::new();
        for (t, topic) in s.topics {
            for (p, part) in topic.partitions {
                if p >= 0 && part.desired {
                    // read_committed reads up to the last stable offset.
                    m.insert((t.clone(), p), (part.ls_offset, part.app_offset));
                }
            }
        }
        *lock(&self.shared.stats) = m;
    }
}

impl ConsumerContext for Ctx {}

type Reader = BaseConsumer<Ctx>;

/// The current simulated day and its wall-clock start: the latest `sim_date` on
/// the compacted instruments topic, and the earliest record time among its records.
fn day_start(env: &KafkaEnv) -> Result<Option<(String, i64)>> {
    let c: BaseConsumer = env
        .consumer(None, true)?
        .set("queued.max.messages.kbytes", "2048")
        .create()?;
    let (low, high) = c
        .fetch_watermarks(topics::INSTRUMENTS, 0, TIMEOUT)
        .context("instruments watermarks")?;
    if high <= low {
        return Ok(None);
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::INSTRUMENTS, 0, Offset::Beginning)?;
    c.assign(&tpl)?;
    #[derive(serde::Deserialize)]
    struct Day {
        sim_date: String,
    }
    let mut best: Option<(String, i64)> = None;
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        let Some(m) = c.poll(Duration::from_secs(5)) else {
            break; // read_committed stops before trailing markers
        };
        let m = m?;
        let ts = m.timestamp().to_millis().unwrap_or(0);
        if let Some(d) = m
            .payload()
            .and_then(|p| serde_json::from_slice::<Day>(p).ok())
        {
            best = match best {
                Some((bd, bts)) if bd > d.sim_date => Some((bd, bts)),
                Some((bd, bts)) if bd == d.sim_date => Some((bd, bts.min(ts))),
                _ => Some((d.sim_date, ts)),
            };
        }
        if m.offset() + 1 >= high {
            break;
        }
    }
    Ok(best)
}

fn partitions(c: &Reader, topic: &str) -> Result<i32> {
    let md = c
        .fetch_metadata(Some(topic), TIMEOUT)
        .with_context(|| format!("metadata of {topic}"))?;
    Ok(md
        .topics()
        .first()
        .map_or(0, |t| t.partitions().len() as i32))
}

/// Seek every audited partition to the start of the simulated day; a fresh view.
/// Returns each partition's high watermark: records from there on are live
/// (their latency counts).
fn reset_view(
    env: &KafkaEnv,
    c: &Reader,
    shared: &Shared,
    reason: &str,
) -> Result<HashMap<(String, i32), i64>> {
    let day = day_start(env)?;
    let mut tpl = TopicPartitionList::new();
    let mut marks = HashMap::new();
    for topic in AUDITED {
        for p in 0..partitions(c, topic)? {
            let (low, high) = c.fetch_watermarks(topic, p, TIMEOUT)?;
            marks.insert((topic.to_owned(), p), (low, high));
            match &day {
                Some((_, t0)) => tpl.add_partition_offset(topic, p, Offset::Offset(*t0))?,
                None => tpl.add_partition_offset(topic, p, Offset::Beginning)?,
            }
        }
    }
    let starts = if day.is_some() {
        c.offsets_for_times(tpl, TIMEOUT)
            .context("offsetsForTimes")?
    } else {
        tpl
    };
    let mut assign = TopicPartitionList::new();
    let mut from_day_start = BTreeMap::new();
    let mut live_from = HashMap::new();
    for e in starts.elements() {
        let (low, high) = marks[&(e.topic().to_owned(), e.partition())];
        let start = match e.offset() {
            Offset::Offset(o) => o,
            Offset::End => high,
            _ => low,
        };
        // Retention may have deleted the day's start where the view starts at the log start.
        from_day_start.insert(tp(e.topic(), e.partition()), start > low || low == 0);
        assign.add_partition_offset(e.topic(), e.partition(), Offset::Offset(start))?;
        live_from.insert((e.topic().to_owned(), e.partition()), high);
    }
    c.assign(&assign)
        .context("assigning the audited partitions")?;
    let whole = from_day_start.values().filter(|v| **v).count();
    let start = ViewStart {
        sim_date: day.as_ref().map(|d| d.0.clone()),
        day_start_ms: day.as_ref().map(|d| d.1),
        from_day_start,
    };
    shared.event(
        "view-reset",
        json!({"reason": reason, "sim_date": start.sim_date, "day_start_ms": start.day_start_ms,
               "partitions": assign.count(), "from_day_start": whole}),
    );
    *lock(&shared.audit) = Audit::new(start);
    *lock(&shared.view_since) = ex11_common::now();
    *lock(&shared.assigned) = assign
        .elements()
        .iter()
        .map(|e| (e.topic().to_owned(), e.partition()))
        .collect();
    Ok(live_from)
}

fn consume(
    env: KafkaEnv,
    shared: Arc<Shared>,
    mut spec_rx: watch::Receiver<Arc<SpecView<AuditorSpec>>>,
    shutdown: Arc<AtomicBool>,
) -> Result<()> {
    let c: Reader = env
        .consumer(None, true)?
        .set("statistics.interval.ms", "5000")
        // Catch-up memory (a replay of the whole simulated day on 15 partitions) must fit the
        // pod's 128 Mi: librdkafka's prefetch is bounded by the payload bytes and the message
        // count it queues, so both are small, and so are the fetches (K.4a: OOMKilled at 4 MiB).
        .set("queued.max.messages.kbytes", "1024")
        .set("queued.min.messages", "2000")
        .set("fetch.max.bytes", "1048576")
        .set("max.partition.fetch.bytes", "131072")
        .create_with_context(Ctx {
            shared: shared.clone(),
        })
        .context("creating the reader")?;
    let defaults = AuditorKnobs::default();
    let mut knobs = shared.knobs();
    let mut live_from = reset_view(&env, &c, &shared, "start")?;
    let mut applied_reset = knobs.reset_view.clone();
    let mut applied_pause: Option<bool> = None;
    let mut counts: HashMap<&str, i32> = HashMap::new();
    for t in AUDITED {
        counts.insert(t, partitions(&c, t)?);
    }
    let mut metadata_at = Instant::now();
    shared.ready.store(true, Ordering::SeqCst);
    shared.event("started", json!({"effective": knobs}));
    while !shutdown.load(Ordering::SeqCst) {
        if spec_rx.has_changed().unwrap_or(false) {
            let view = spec_rx.borrow_and_update().clone();
            match defaults.apply(&view.spec) {
                Ok(next) => {
                    knobs = next;
                    *shared.knobs.write().expect("knobs lock") = knobs.clone();
                    *lock(&shared.spec_error) = view.error.clone();
                    shared.generation.store(view.generation, Ordering::SeqCst);
                    if knobs.reset_view != applied_reset {
                        live_from = reset_view(&env, &c, &shared, "lab")?;
                        applied_reset = knobs.reset_view.clone();
                        applied_pause = None;
                    }
                    shared.event(
                        "spec-applied",
                        json!({"generation": view.generation, "effective": knobs}),
                    );
                    shared.changed.notify_one();
                }
                Err(e) => *lock(&shared.spec_error) = Some(e),
            }
        }
        let pause = !knobs.running;
        if applied_pause != Some(pause) {
            if let Ok(tpl) = c.assignment() {
                let r = if pause { c.pause(&tpl) } else { c.resume(&tpl) };
                if let Err(e) = r {
                    warn!(error = %e, pause, "pause/resume");
                }
            }
            if applied_pause.is_some() || pause {
                shared.event(if pause { "paused" } else { "resumed" }, json!({}));
            }
            applied_pause = Some(pause);
            shared.paused.store(pause, Ordering::SeqCst);
            shared.changed.notify_one();
        }
        // Partitions added to an audited topic (experiment G2) join from their beginning.
        if metadata_at.elapsed() >= Duration::from_secs(60) {
            metadata_at = Instant::now();
            for t in AUDITED {
                let n = partitions(&c, t).unwrap_or(0);
                let had = counts.get(t).copied().unwrap_or(0);
                if n > had {
                    let mut tpl = TopicPartitionList::new();
                    for p in had..n {
                        tpl.add_partition_offset(t, p, Offset::Beginning)?;
                        live_from.insert((t.to_owned(), p), 0);
                        lock(&shared.assigned).push((t.to_owned(), p));
                    }
                    c.incremental_assign(&tpl)?;
                    if pause {
                        c.pause(&tpl)?;
                    }
                    shared.event(
                        "partitions-added",
                        json!({"topic": t, "from": had, "to": n}),
                    );
                    counts.insert(t, n);
                }
            }
        }
        let m = match c.poll(Duration::from_millis(200)) {
            None => continue,
            Some(Err(e)) => {
                warn!(error = %e, "reader error");
                continue;
            }
            Some(Ok(m)) => m,
        };
        let (topic, partition, offset) = (m.topic(), m.partition(), m.offset());
        let payload = m.payload().unwrap_or_default();
        let mut a = lock(&shared.audit);
        if topic == topics::BARS_1M {
            match serde_json::from_slice::<BarCheck>(payload) {
                Ok(b) => {
                    a.bar(topic, partition, offset, &b);
                }
                Err(e) => a.poison(topic, partition, offset, e.to_string()),
            }
        } else {
            match serde_json::from_slice::<Sequenced>(payload) {
                Ok(s) => {
                    a.seq(topic, partition, offset, &s);
                }
                Err(e) => a.poison(topic, partition, offset, e.to_string()),
            }
        }
        if offset
            >= live_from
                .get(&(topic.to_owned(), partition))
                .copied()
                .unwrap_or(0)
            && let Some(ts) = m.timestamp().to_millis()
        {
            let now = chrono::Utc::now().timestamp_millis();
            a.latency(topic, (now - ts) as f64 / 1000.0);
        }
    }
    shared.event("stopping", json!({}));
    Ok(())
}

fn report(shared: &Shared) -> Value {
    let a = lock(&shared.audit);
    let topics: BTreeMap<&String, Value> = a
        .topics
        .iter()
        .map(|(t, r)| {
            let mut v = serde_json::to_value(r).unwrap_or_default();
            v["latency"]["p50_s"] = json!(r.latency.quantile(0.5));
            v["latency"]["p99_s"] = json!(r.latency.quantile(0.99));
            v["latency"]["mean_s"] =
                json!((r.latency.count > 0).then(|| r.latency.sum_s / r.latency.count as f64));
            (t, v)
        })
        .collect();
    json!({
        "component": COMPONENT,
        "clean": a.clean(),
        "running": shared.knobs().running,
        "view": {
            "since": *lock(&shared.view_since),
            "sim_date": a.start.sim_date,
            "day_start": a.start.day_start_ms.and_then(chrono::DateTime::from_timestamp_millis)
                .map(ex11_common::fmt_time),
            "partitions": a.start.from_day_start.len(),
            "from_day_start": a.start.from_day_start.values().filter(|v| **v).count(),
        },
        "topics": topics,
        "offsets": a.offsets,
        "recent": a.recent,
    })
}

fn totals(shared: &Shared) -> BTreeMap<String, u64> {
    let a = lock(&shared.audit);
    let mut t: BTreeMap<String, u64> = BTreeMap::new();
    for r in a.topics.values() {
        for (k, v) in [
            ("records", r.records),
            ("keys", r.keys),
            ("gaps", r.gaps),
            ("missing", r.missing),
            ("duplicates", r.duplicates),
            ("reordered", r.reordered),
            ("baseline_keys", r.baseline_keys),
            ("poison", r.poison),
            ("bar_violations", r.bar_violations),
        ] {
            *t.entry(k.to_owned()).or_default() += v;
        }
    }
    t
}

fn consumer_status(shared: &Shared) -> ConsumerStatus {
    let stats = lock(&shared.stats).clone();
    let partitions: Vec<PartitionStatus> = lock(&shared.assigned)
        .iter()
        .map(|(t, p)| {
            let s = stats.get(&(t.clone(), *p));
            let high = s.map(|s| s.0).filter(|v| *v >= 0);
            let position = s.map(|s| s.1).filter(|v| *v >= 0);
            PartitionStatus {
                topic: t.clone(),
                partition: *p,
                position,
                committed: None,
                high,
                lag: high.zip(position).map(|(h, p)| (h - p).max(0)),
                batch_first: None,
                batch_records: None,
            }
        })
        .collect();
    ConsumerStatus {
        group: None,
        protocol: "assign".into(),
        paused: shared.paused.load(Ordering::SeqCst),
        backpressure: false,
        lag: partitions.iter().filter_map(|p| p.lag).sum(),
        partitions,
        totals: totals(shared),
    }
}

async fn status_loop(shared: Arc<Shared>, reporter: Reporter) {
    let records = |shared: &Shared, topic: &str| {
        lock(&shared.audit)
            .topics
            .get(topic)
            .map_or(0, |t| t.records)
    };
    let mut last = (
        Instant::now(),
        records(&shared, topics::TRADES),
        records(&shared, topics::QUOTES),
        totals(&shared).get("records").copied().unwrap_or(0),
    );
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            _ = shared.changed.notified() => {}
        }
        let now = (
            Instant::now(),
            records(&shared, topics::TRADES),
            records(&shared, topics::QUOTES),
            totals(&shared).get("records").copied().unwrap_or(0),
        );
        let dt = now.0.duration_since(last.0).as_secs_f64().max(0.001);
        // A view reset restarts the counters: no negative rates.
        let rate = |a: u64, b: u64| a.saturating_sub(b) as f64 / dt;
        let rates = Rates {
            events_per_s: rate(now.3, last.3),
            trades_per_s: rate(now.1, last.1),
            quotes_per_s: rate(now.2, last.2),
        };
        last = now;
        let knobs = shared.knobs();
        let phase = if !shared.ready.load(Ordering::SeqCst) {
            Phase::Starting
        } else if !knobs.running {
            Phase::Paused
        } else {
            Phase::Running
        };
        let status = Status {
            observed_generation: shared.generation.load(Ordering::SeqCst),
            phase,
            effective: serde_json::to_value(&knobs).unwrap_or_default(),
            config_hash: None,
            position: None,
            checkpoint: None,
            rates: Some(rates),
            totals: None,
            pending: Value::Null,
            message: lock(&shared.spec_error).clone(),
            consumer: Some(Box::new(consumer_status(&shared))),
            crashed_generation: None,
        };
        if let Err(e) = reporter.status(status).await {
            warn!(error = %e, "status write failed");
        }
    }
}

/// (name, type, help, value): one Prometheus series per audited topic.
type Series = (
    &'static str,
    &'static str,
    &'static str,
    fn(&audit::TopicReport) -> u64,
);

fn metrics(shared: &Shared) -> String {
    let a = lock(&shared.audit);
    let mut s = String::new();
    let series: [Series; 7] = [
        (
            "ex11_audit_records_total",
            "counter",
            "Records audited.",
            |r| r.records,
        ),
        (
            "ex11_audit_gaps_total",
            "counter",
            "Seqs found missing at a jump.",
            |r| r.gaps,
        ),
        (
            "ex11_audit_missing",
            "gauge",
            "Gaps not filled by a reordered record.",
            |r| r.missing,
        ),
        (
            "ex11_audit_duplicates_total",
            "counter",
            "Seqs seen twice.",
            |r| r.duplicates,
        ),
        (
            "ex11_audit_reordered_total",
            "counter",
            "Seqs that arrived after a higher one.",
            |r| r.reordered,
        ),
        (
            "ex11_audit_poison_total",
            "counter",
            "Records that don't parse.",
            |r| r.poison,
        ),
        (
            "ex11_audit_bar_violations_total",
            "counter",
            "Bars breaking low <= open, close <= high or empty.",
            |r| r.bar_violations,
        ),
    ];
    for (name, kind, help, get) in series {
        let _ = writeln!(s, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (t, r) in &a.topics {
            let _ = writeln!(s, "{name}{{topic=\"{t}\"}} {}", get(r));
        }
    }
    let name = "ex11_e2e_latency_seconds";
    let _ = writeln!(
        s,
        "# HELP {name} Consume wall time minus record timestamp, for records past the view's start.\n# TYPE {name} histogram"
    );
    for (t, r) in &a.topics {
        let l = &r.latency;
        for (b, c) in audit::BUCKETS
            .iter()
            .zip(l.buckets.iter().chain(std::iter::repeat(&0)))
        {
            let _ = writeln!(s, "{name}_bucket{{topic=\"{t}\",le=\"{b}\"}} {c}");
        }
        let _ = writeln!(s, "{name}_bucket{{topic=\"{t}\",le=\"+Inf\"}} {}", l.count);
        let _ = writeln!(s, "{name}_sum{{topic=\"{t}\"}} {}", l.sum_s);
        let _ = writeln!(s, "{name}_count{{topic=\"{t}\"}} {}", l.count);
    }
    s
}

async fn serve(addr: String, shared: Arc<Shared>) -> Result<()> {
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(|State(s): State<Arc<Shared>>| async move {
                if s.ready.load(Ordering::SeqCst) {
                    (StatusCode::OK, "ready")
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "starting")
                }
            }),
        )
        .route(
            "/metrics",
            get(|State(s): State<Arc<Shared>>| async move { metrics(&s) }),
        )
        .route(
            "/report",
            get(|State(s): State<Arc<Shared>>| async move { Json(report(&s)) }),
        )
        .with_state(shared);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

#[tokio::main]
async fn main() {
    ex11_common::init_logging();
    if let Err(e) = run(Cli::parse()).await {
        error!("{e:#}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<()> {
    let env = KafkaEnv::from_env(COMPONENT)?;
    info!(bootstrap = %env.bootstrap, principal = env.principal(), "connecting to Kafka");
    let spec_rx = plane::watch_spec::<AuditorSpec>(&env, COMPONENT).await?;
    let (knobs, generation, spec_error) = {
        let v = spec_rx.borrow();
        match AuditorKnobs::default().apply(&v.spec) {
            Ok(k) => (k, v.generation, v.error.clone()),
            Err(e) => (AuditorKnobs::default(), v.generation, Some(e)),
        }
    };
    let reporter = Reporter::new(&env, COMPONENT, &cli.instance)?;
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        audit: Mutex::new(Audit::default()),
        knobs: RwLock::new(knobs),
        generation: AtomicU64::new(generation),
        spec_error: Mutex::new(spec_error),
        ready: AtomicBool::new(false),
        paused: AtomicBool::new(false),
        stats: Mutex::default(),
        assigned: Mutex::default(),
        view_since: Mutex::new(ex11_common::now()),
        events: events_tx,
        changed: Notify::new(),
    });
    {
        let reporter = reporter.clone();
        tokio::spawn(async move {
            while let Some((kind, details)) = events_rx.recv().await {
                reporter.event(&kind, details).await;
            }
        });
    }
    if !cli.http.is_empty() {
        let (addr, s) = (cli.http.clone(), shared.clone());
        tokio::spawn(async move {
            if let Err(e) = serve(addr, s).await {
                error!("http listener: {e:#}");
            }
        });
    }
    tokio::spawn(status_loop(shared.clone(), reporter));
    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let flag = shutdown.clone();
        tokio::spawn(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            info!("shutting down");
            flag.store(true, Ordering::SeqCst);
        });
    }
    tokio::task::spawn_blocking(move || consume(env, shared, spec_rx, shutdown))
        .await
        .context("the reader thread")?
}
