//! Bounded runs (DESIGN §3.1): "publish exactly `count` deterministic trades
//! into `target`", next to the continuous stream and without touching it.
//!
//! A run's trades are the first `count` trades of the market of `(seed,
//! universe)` from `start_date`, generated with the Git-default event knobs, so
//! the same spec always gives the same events. Progress goes to
//! `ex11.lab.state.v1` (`market-sim/run/<id>`) and the timeline; a restart
//! resumes from the last acknowledged record, and removing the control record
//! (a tombstone) cancels the run.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use ex11_common::control::{
    Delivery, KeyMode, MaxPace, Pace, Partitioner, Phase, RunSpec, RunState, StateBody,
    StateRecord, keys,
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

use crate::output::{self, OutRecord, Render};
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
                Some(s) if run_generation(&s) == Some(*generation) => s.delivered,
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
    async fn state(
        &self,
        published: u64,
        delivered: u64,
        phase: Phase,
        started: &str,
        msg: Option<String>,
    ) {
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
                published,
                delivered,
                phase,
                started_at: started.to_owned(),
                finished_at: finished,
                message: Some(format!(
                    "generation={}{}",
                    self.generation,
                    msg.map(|m| format!(" {m}")).unwrap_or_default()
                )),
            }),
        };
        let r = output::json_record(topics::STATE, &keys::run(COMPONENT, &self.id), Some(&rec));
        if let Err(e) = output::deliver(&self.ctl, &r).await {
            warn!(error = %e, "writing run state failed");
        }
    }

    async fn event(&self, kind: &str, details: serde_json::Value) {
        let e = LabEvent {
            component: COMPONENT.into(),
            instance: self.instance.clone(),
            at: ex11_common::now(),
            kind: kind.into(),
            sim_time: None,
            details,
        };
        if let Err(err) = output::deliver(&self.ctl, &output::event_record(&e)).await {
            warn!(error = %err, "writing a timeline event failed");
        }
    }

    async fn run(self, mut cancelled: watch::Receiver<bool>) -> Result<()> {
        let started = ex11_common::now();
        let spec = &self.spec;
        if !topics::is_run_target(&spec.target) {
            self.state(
                0,
                0,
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
        let producer: output::Producer_ = self
            .env
            .producer(&settings)?
            .create_with_context(output::Ctx)?;
        let transactional = settings.transactional_id.is_some();
        if transactional {
            tokio::task::block_in_place(|| {
                producer.init_transactions(Timeout::After(Duration::from_secs(60)))
            })?;
        }
        let partitions = match output::partition_count(&self.ctl, &spec.target).await {
            Ok(n) => n,
            Err(e) => {
                self.state(0, 0, Phase::Failed, &started, Some(e.to_string()))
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
        let params = self.cfg.knobs.gen_params();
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
        let mut published = self.resume;
        let mut seen = 0u64;
        let mut last_report = Instant::now();
        let mut buf = Vec::new();
        let mut txn_open = false;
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
                }
                let f = output::enqueue(&producer, &r).await?;
                if settings.acks == ex11_common::kafka::Acks::Zero {
                    delivered.fetch_add(1, Ordering::Relaxed);
                } else {
                    ftx.send(f).await.ok();
                }
                published += 1;
                self.stats.runs_published.fetch_add(1, Ordering::Relaxed);
                if let Some(rate) = rate {
                    let due = Duration::from_secs_f64((published - self.resume) as f64 / rate);
                    if let Some(wait) = due.checked_sub(t0.elapsed()) {
                        tokio::time::sleep(wait).await;
                    }
                }
                if transactional && published.is_multiple_of(10_000) {
                    tokio::task::block_in_place(|| {
                        producer.commit_transaction(Timeout::After(Duration::from_secs(60)))
                    })?;
                    txn_open = false;
                }
                if last_report.elapsed() >= Duration::from_secs(1) {
                    last_report = Instant::now();
                    self.state(
                        published,
                        delivered.load(Ordering::Relaxed),
                        Phase::Running,
                        &started,
                        None,
                    )
                    .await;
                    self.event("run-progress", serde_json::json!({"run_id": self.id, "published": published, "count": spec.count})).await;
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
            }
        }
        tokio::task::block_in_place(|| producer.flush(Timeout::After(Duration::from_secs(60))))
            .context("flushing the run")?;
        drop(ftx);
        waiter.await.ok();
        let (d, errs) = (
            delivered.load(Ordering::Relaxed),
            errors.load(Ordering::Relaxed),
        );
        if errs > 0 && outcome == Phase::Done {
            outcome = Phase::Failed;
        }
        let msg = (errs > 0).then(|| format!("{errs} records not acknowledged"));
        self.state(published, d, outcome, &started, msg).await;
        self.event(
            "run-finished",
            serde_json::json!({
                "run_id": self.id, "phase": outcome, "published": published, "delivered": d,
                "errors": errs, "seconds": t0.elapsed().as_secs_f64(),
            }),
        )
        .await;
        info!(run = %self.id, ?outcome, published, delivered = d, "bounded run finished");
        Ok(())
    }
}
