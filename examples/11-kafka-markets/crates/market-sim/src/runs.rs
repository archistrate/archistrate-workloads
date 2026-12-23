//! Bounded runs (DESIGN §3.1): "publish exactly `count` deterministic trades
//! into `target`", next to the continuous stream and without touching it.
//!
//! A run's trades are the first `count` trades of the market of `(seed,
//! universe)` from `start_date`, generated with the Git-default event knobs, so
//! the same spec always gives the same events. Progress goes to
//! `ex11.lab.state.v1` (`market-sim/run/<id>`) and the timeline; a restart
//! resumes from the last acknowledged record, and removing the control record
//! (a tombstone) cancels the run.
//!
//! `skew`, `buffer_kb` and `on_full` are the levers of experiments G1 and B3. With
//! `on_full: drop` the dropped records depend on timing, so such a run isn't
//! repeatable, and a restart resumes it only approximately.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use ex11_common::control::{
    Delivery, KeyMode, MaxPace, OnFull, Pace, Partitioner, Phase, RunProducer, RunSpec, RunState,
    StateBody, StateRecord, keys,
};
use ex11_common::events::LabEvent;
use ex11_common::kafka::KafkaEnv;
use ex11_common::topics;
use market_sim::config::{Config, producer_settings};
use market_sim::market::{Emission, Sim};
use rdkafka::producer::Producer;
use rdkafka::util::Timeout;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::output::{self, OutRecord, Render, RunStats};
use crate::plane::COMPONENT;
use crate::stats::Stats;

struct Running {
    generation: u64,
    cancel: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

pub struct Runs {
    cfg: Arc<Config>,
    env: KafkaEnv,
    instance: String,
    source_prefix: String,
    ctl: Arc<output::Producer_>,
    stats: Arc<Stats>,
    /// Unfinished runs found in the state topic at start (resume points).
    known: BTreeMap<String, RunState>,
    /// run-id → the control generation that already ran to an end.
    ended: BTreeMap<String, u64>,
    running: BTreeMap<String, Running>,
}

impl Runs {
    pub fn new(
        cfg: Arc<Config>,
        env: KafkaEnv,
        instance: &str,
        source_prefix: &str,
        ctl: Arc<output::Producer_>,
        stats: Arc<Stats>,
        known: BTreeMap<String, RunState>,
    ) -> Self {
        let ended = known
            .iter()
            .filter(|(_, s)| matches!(s.phase, Phase::Done | Phase::Failed | Phase::Cancelled))
            .filter_map(|(id, s)| Some((id.clone(), run_generation(s)?)))
            .collect();
        Self {
            ended,
            cfg,
            env,
            instance: instance.to_owned(),
            source_prefix: source_prefix.to_owned(),
            ctl,
            stats,
            known,
            running: BTreeMap::new(),
        }
    }

    /// Start new runs, cancel removed or replaced ones. A run that ended (done,
    /// failed or cancelled) isn't repeated; a new generation of its control
    /// record starts it again from zero. Call on every control change and periodically.
    pub fn reconcile(&mut self, specs: &BTreeMap<String, (u64, RunSpec)>) {
        let mut ended = Vec::new();
        for (id, r) in &self.running {
            let current = specs.get(id).is_some_and(|(g, _)| *g == r.generation);
            if r.handle.is_finished() {
                ended.push((id.clone(), r.generation));
            } else if !current {
                let _ = r.cancel.send(true);
            }
        }
        for (id, generation) in ended {
            self.running.remove(&id);
            self.ended.insert(id, generation);
        }
        for (id, (generation, spec)) in specs {
            if self.running.contains_key(id) || self.ended.get(id) == Some(generation) {
                continue;
            }
            let resume = match self.known.remove(id) {
                Some(s) if run_generation(&s) == Some(*generation) => {
                    s.delivered + s.dropped.unwrap_or(0)
                }
                _ => 0,
            };
            let (cancel, cancelled) = watch::channel(false);
            let task = RunTask {
                cfg: self.cfg.clone(),
                env: self.env.clone(),
                instance: self.instance.clone(),
                source_prefix: self.source_prefix.clone(),
                ctl: self.ctl.clone(),
                stats: self.stats.clone(),
                id: id.clone(),
                generation: *generation,
                spec: spec.clone(),
                resume,
            };
            info!(run = %id, generation, resume, "starting bounded run");
            let handle = tokio::spawn(async move {
                if let Err(e) = task.run(cancelled).await {
                    warn!(error = %e, "bounded run failed");
                }
            });
            self.running.insert(
                id.clone(),
                Running {
                    generation: *generation,
                    cancel,
                    handle,
                },
            );
        }
    }
}

/// Runs record their control generation in the message (`generation=<n>`), so a
/// restart can tell whether a finished run belongs to the current record.
fn run_generation(s: &RunState) -> Option<u64> {
    s.message
        .as_deref()?
        .split_whitespace()
        .find_map(|w| w.strip_prefix("generation=")?.parse().ok())
}

/// What a run has done so far.
#[derive(Debug, Clone, Default)]
struct Tally {
    published: u64,
    delivered: u64,
    dropped: u64,
    producer: Option<RunProducer>,
}

struct RunTask {
    cfg: Arc<Config>,
    env: KafkaEnv,
    instance: String,
    source_prefix: String,
    ctl: Arc<output::Producer_>,
    stats: Arc<Stats>,
    id: String,
    generation: u64,
    spec: RunSpec,
    resume: u64,
}

impl RunTask {
    fn state_record(
        &self,
        t: Tally,
        phase: Phase,
        started: &str,
        msg: Option<String>,
    ) -> OutRecord {
        let finished =
            matches!(phase, Phase::Done | Phase::Failed | Phase::Cancelled).then(ex11_common::now);
        let rec = StateRecord {
            component: COMPONENT.into(),
            instance: self.instance.clone(),
            updated_at: ex11_common::now(),
            body: StateBody::Run(RunState {
                run_id: self.id.clone(),
                target: self.spec.target.clone(),
                count: self.spec.count,
                published: t.published,
                delivered: t.delivered,
                phase,
                started_at: started.to_owned(),
                finished_at: finished,
                message: Some(format!(
                    "generation={}{}",
                    self.generation,
                    msg.map(|m| format!(" {m}")).unwrap_or_default()
                )),
                dropped: (t.dropped > 0).then_some(t.dropped),
                producer: t.producer,
            }),
        };
        output::json_record(topics::STATE, &keys::run(COMPONENT, &self.id), Some(&rec))
    }

    async fn state(&self, t: Tally, phase: Phase, started: &str, msg: Option<String>) {
        let r = self.state_record(t, phase, started, msg);
        if let Err(e) = output::deliver(&self.ctl, &r).await {
            warn!(error = %e, "writing run state failed");
        }
    }

    fn event_record(&self, kind: &str, details: serde_json::Value) -> OutRecord {
        output::event_record(&LabEvent {
            component: COMPONENT.into(),
            instance: self.instance.clone(),
            at: ex11_common::now(),
            kind: kind.into(),
            sim_time: None,
            details,
        })
    }

    async fn event(&self, kind: &str, details: serde_json::Value) {
        if let Err(err) = output::deliver(&self.ctl, &self.event_record(kind, details)).await {
            warn!(error = %err, "writing a timeline event failed");
        }
    }

    /// The run goes on without the acknowledgements: the leader of the state or timeline
    /// topic may be the broker an experiment has just stopped (O4).
    async fn progress(&self, t: Tally, started: &str) {
        let details = serde_json::json!({"run_id": self.id, "published": t.published, "count": self.spec.count});
        for r in [
            self.state_record(t, Phase::Running, started, None),
            self.event_record("run-progress", details),
        ] {
            if let Err(e) = output::enqueue(&self.ctl, &r).await {
                warn!(error = %e, "reporting the run's progress failed");
            }
        }
    }

    async fn run(self, mut cancelled: watch::Receiver<bool>) -> Result<()> {
        let started = ex11_common::now();
        let spec = &self.spec;
        if !topics::is_run_target(&spec.target) {
            self.state(
                Tally::default(),
                Phase::Failed,
                &started,
                Some(format!(
                    "target {} is not ex11.markets.* or ex11.scratch.*",
                    spec.target
                )),
            )
            .await;
            bail!("bad run target");
        }
        let delivery = spec.delivery.unwrap_or(Delivery::Idempotent);
        let txn_id = format!("ex11.market-sim.{}.run.{}", self.instance, self.id);
        let settings = producer_settings(
            delivery,
            spec.acks,
            spec.linger_ms.unwrap_or(self.cfg.knobs.linger_ms),
            Some(txn_id),
        )?;
        let run_stats = Arc::new(Mutex::new(RunStats::default()));
        let mut client = self.env.producer(&settings)?;
        client
            .set("statistics.interval.ms", "1000")
            // The default is 5 minutes: a run has to see partitions added while it publishes (G2).
            .set("topic.metadata.refresh.interval.ms", "10000");
        if let Some(kb) = spec.buffer_kb {
            client.set("queue.buffering.max.kbytes", kb.to_string());
        }
        let producer: output::Producer_ = client.create_with_context(output::Ctx {
            run: Some(run_stats.clone()),
        })?;
        let transactional = settings.transactional_id.is_some();
        if transactional {
            tokio::task::block_in_place(|| {
                producer.init_transactions(Timeout::After(Duration::from_secs(60)))
            })?;
        }
        let partitions = match output::partition_count(&self.ctl, &spec.target).await {
            Ok(n) => n,
            Err(e) => {
                self.state(
                    Tally::default(),
                    Phase::Failed,
                    &started,
                    Some(e.to_string()),
                )
                .await;
                return Err(e);
            }
        };
        let seed = spec.seed.unwrap_or(self.cfg.knobs.seed);
        let universe = spec.universe.unwrap_or(self.cfg.knobs.universe);
        let producer_id = format!("{}.run.{}", self.instance, self.id);
        let mut sim = Sim::new(self.cfg.clone(), seed, universe, &producer_id)?;
        let mut render = Render::new(&self.source_prefix, &producer_id);
        render.key_mode = spec.key_mode.unwrap_or(KeyMode::SecurityId);
        render.partitioner = spec.partitioner.unwrap_or(Partitioner::Murmur2Random);
        let mut params = self.cfg.knobs.gen_params();
        if let Some(skew) = spec.skew {
            params.skew = skew;
        }
        let on_full = spec.on_full.unwrap_or_default();
        let rate = match spec.pace {
            None | Some(Pace::Max(MaxPace::Max)) => None,
            Some(Pace::Rate(r)) => Some(r),
        };
        self.event("run-started", serde_json::json!({
            "run_id": self.id, "target": spec.target, "count": spec.count, "seed": seed, "universe": universe,
            "delivery": delivery, "resume_from": self.resume,
        }))
        .await;

        // Deliveries are awaited in order by a helper task; `delivered` is the resume point.
        let delivered = Arc::new(AtomicU64::new(self.resume));
        let errors = Arc::new(AtomicU64::new(0));
        let (ftx, mut frx) = mpsc::channel::<rdkafka::producer::DeliveryFuture>(100_000);
        let (d2, e2) = (delivered.clone(), errors.clone());
        let waiter = tokio::spawn(async move {
            while let Some(f) = frx.recv().await {
                if matches!(f.await, Ok(Ok(_))) {
                    d2.fetch_add(1, Ordering::Relaxed);
                } else {
                    e2.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        let t0 = Instant::now();
        let (mut dropped, mut queue_full, mut blocked) = (0u64, 0u64, Duration::ZERO);
        // A transactional run resumes after its last commit: an acknowledged record of an
        // open transaction is aborted when the generator dies.
        let committed = AtomicU64::new(self.resume);
        let tally =
            |published: u64, dropped: u64, queue_full: u64, blocked: Duration, took: Duration| {
                let s = run_stats
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let r3 = |x: f64| (x * 1000.0).round() / 1000.0;
                Tally {
                    published,
                    delivered: if transactional {
                        committed.load(Ordering::Relaxed)
                    } else {
                        delivered.load(Ordering::Relaxed)
                    },
                    dropped,
                    producer: Some(RunProducer {
                        seconds: r3(took.as_secs_f64()),
                        queue_full,
                        blocked_ms: blocked.as_millis() as u64,
                        throttle_ms_max: s.throttle_ms_max,
                        queue_ms_avg: r3(s.queue_ms_avg()),
                        queue_ms_max: r3(s.queue_ms_max),
                        rtt_ms_avg: r3(s.rtt_ms_avg()),
                        sent_bytes: s.sent_bytes,
                        records_per_batch: r3(s.records_per_batch()),
                        request_timeouts: s.request_timeouts.total,
                        disconnects: s.disconnects.total,
                    }),
                }
            };
        let mut published = self.resume;
        let mut seen = 0u64;
        let mut last_report = Instant::now();
        let mut buf = Vec::new();
        let mut txn_open = false;
        let mut txn_at = Instant::now();
        let mut outcome = Phase::Done;
        'outer: while published < spec.count {
            if sim.day_done() {
                sim.next_day(seed, universe)?;
            }
            buf.clear();
            sim.step_into(&params, &mut buf);
            for e in buf.iter().filter(|e| matches!(e, Emission::Trade { .. })) {
                seen += 1;
                if seen <= self.resume {
                    continue;
                }
                if *cancelled.borrow_and_update() {
                    outcome = Phase::Cancelled;
                    break 'outer;
                }
                let r: OutRecord = render.emission(
                    e,
                    &spec.target,
                    &spec.target,
                    sim.instruments(),
                    |_| Some(partitions),
                    0,
                );
                if transactional && !txn_open {
                    producer.begin_transaction()?;
                    txn_open = true;
                    txn_at = Instant::now();
                }
                let mut sent = output::try_enqueue(&producer, &r)?;
                if sent.is_none() {
                    queue_full += 1;
                    match on_full {
                        OnFull::Drop => dropped += 1,
                        OnFull::Block => {
                            let since = Instant::now();
                            sent = Some(output::enqueue(&producer, &r).await?);
                            blocked += since.elapsed();
                        }
                    }
                }
                match sent {
                    None => {}
                    Some(_) if settings.acks == ex11_common::kafka::Acks::Zero => {
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                    Some(f) => {
                        ftx.send(f).await.ok();
                    }
                }
                published += 1;
                self.stats.runs_published.fetch_add(1, Ordering::Relaxed);
                if let Some(rate) = rate {
                    let due = Duration::from_secs_f64((published - self.resume) as f64 / rate);
                    if let Some(wait) = due.checked_sub(t0.elapsed()) {
                        tokio::time::sleep(wait).await;
                    }
                }
                if transactional
                    && (published.is_multiple_of(10_000) || txn_at.elapsed().as_secs() >= 1)
                {
                    tokio::task::block_in_place(|| {
                        producer.commit_transaction(Timeout::After(Duration::from_secs(60)))
                    })?;
                    txn_open = false;
                    committed.store(published - dropped, Ordering::Relaxed);
                }
                if last_report.elapsed() >= Duration::from_secs(1) {
                    last_report = Instant::now();
                    self.progress(
                        tally(published, dropped, queue_full, blocked, t0.elapsed()),
                        &started,
                    )
                    .await;
                }
                if published >= spec.count {
                    break 'outer;
                }
            }
        }
        if txn_open {
            if outcome == Phase::Cancelled {
                tokio::task::block_in_place(|| {
                    producer.abort_transaction(Timeout::After(Duration::from_secs(60)))
                })?;
            } else {
                tokio::task::block_in_place(|| {
                    producer.commit_transaction(Timeout::After(Duration::from_secs(60)))
                })?;
                committed.store(published - dropped, Ordering::Relaxed);
            }
        }
        tokio::task::block_in_place(|| producer.flush(Timeout::After(Duration::from_secs(60))))
            .context("flushing the run")?;
        drop(ftx);
        waiter.await.ok();
        let took = t0.elapsed();
        // The last statistics window closes within a second.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let done = tally(published, dropped, queue_full, blocked, took);
        let (d, errs) = (done.delivered, errors.load(Ordering::Relaxed));
        if errs > 0 && outcome == Phase::Done {
            outcome = Phase::Failed;
        }
        let msg = (errs > 0).then(|| format!("{errs} records not acknowledged"));
        let seen_by_producer = serde_json::to_value(&done.producer).unwrap_or_default();
        self.state(done, outcome, &started, msg).await;
        self.event(
            "run-finished",
            serde_json::json!({
                "run_id": self.id, "phase": outcome, "published": published, "delivered": d,
                "errors": errs, "dropped": dropped, "producer": seen_by_producer,
                "seconds": took.as_secs_f64(),
            }),
        )
        .await;
        info!(run = %self.id, ?outcome, published, delivered = d, "bounded run finished");
        Ok(())
    }
}
