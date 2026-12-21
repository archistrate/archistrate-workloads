//! The paced main loop: simulated clock, delivery windows and checkpoints, the
//! day boundary and night gap, live spec changes, restart from the state topic.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::NaiveDate;
use ex11_common::control::{
    DayState, Phase, Segment, SimPosition, StateBody, StateRecord, Status, keys,
};
use ex11_common::events::LabEvent;
use ex11_common::topics;
use market_sim::calendar::{self, fmt_date};
use market_sim::config::{Config, GenParams, Knobs};
use market_sim::market::{DayChange, Emission, Sim};
use market_sim::rng;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::output::{self, KafkaOut, OutRecord, Render};
use crate::plane::{COMPONENT, ControlView, Restored};
use crate::runs::Runs;
use crate::stats::Stats;

pub enum Out {
    Stdout,
    Kafka(Box<KafkaOut>),
}

pub struct Options {
    pub instance: String,
    pub source_prefix: String,
    pub config_text: String,
    /// Stop after this many simulated steps.
    pub max_steps: Option<u64>,
    /// Backfill: emit whole days from..=to as fast as possible, then exit.
    pub backfill: Option<(NaiveDate, NaiveDate)>,
    /// No wall pacing (speed `max`).
    pub speed_max: bool,
}

pub struct Engine {
    cfg: Arc<Config>,
    opts: Options,
    /// Git defaults + command-line overrides; the control record overlays them.
    base: Knobs,
    knobs: Knobs,
    generation: u64,
    control_error: Option<String>,
    sim: Sim,
    segments: Vec<(u32, GenParams)>,
    out: Out,
    render: Render,
    stats: Arc<Stats>,
    control: Option<watch::Receiver<Arc<ControlView>>>,
    runs: Option<Runs>,
    checkpoint: Option<SimPosition>,
    poison_n: u64,
    rates: ex11_common::control::Rates,
    shutdown: Arc<AtomicBool>,
}

impl Engine {
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        cfg: Arc<Config>,
        opts: Options,
        base: Knobs,
        out: Out,
        stats: Arc<Stats>,
        control: Option<watch::Receiver<Arc<ControlView>>>,
        restored: Restored,
        runs: Option<Runs>,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self> {
        let mut knobs = base.clone();
        let mut generation = 0;
        let mut control_error = None;
        if let Some(rx) = &control {
            let view = rx.borrow().clone();
            if let Some((g, spec)) = &view.spec {
                generation = *g;
                match base.apply(spec) {
                    Ok(k) => knobs = k,
                    Err(e) => control_error = Some(format!("spec generation {g} rejected: {e}")),
                }
            }
            control_error = control_error.or(view.error.clone());
        }
        let mut render = Render::new(&opts.source_prefix, &opts.instance);
        render.key_mode = knobs.key_mode;
        render.partitioner = knobs.partitioner;

        let (sim, segments, checkpoint, fresh) =
            match restore(&cfg, &opts.instance, &restored, &knobs) {
                Some((sim, segments, cp)) => (sim, segments, cp, false),
                None => {
                    let sim = Sim::new(cfg.clone(), knobs.seed, knobs.universe, &opts.instance)?;
                    (sim, vec![(0, knobs.gen_params())], None, true)
                }
            };
        let mut engine = Self {
            cfg,
            opts,
            base,
            knobs,
            generation,
            control_error,
            sim,
            segments,
            out,
            render,
            stats,
            control,
            runs,
            checkpoint,
            poison_n: 0,
            rates: Default::default(),
            shutdown,
        };
        let resumed_at = engine.position();
        engine
            .event(
                "started",
                serde_json::json!({
                    "generation": engine.generation, "fresh": fresh, "position": resumed_at,
                    "config_hash": engine.config_hash(),
                }),
            )
            .await;
        if fresh {
            engine.begin_day(DayChange::default()).await?;
        } else {
            // A restart keeps the day it was in; only a changed knob opens a new segment.
            let current = engine.knobs.gen_params();
            if engine.segments.last().map(|(_, p)| p) != Some(&current) {
                engine.segments.push((engine.sim.step(), current));
                engine.write_day().await?;
            }
            info!(sim_date = %engine.sim.sim_date(), step = engine.sim.step(), "resumed from the checkpoint");
        }
        if let (Some(runs), Some(rx)) = (&mut engine.runs, &engine.control) {
            runs.reconcile(&rx.borrow().runs);
        }
        engine.stats.ready.store(true, Ordering::Relaxed);
        Ok(engine)
    }

    fn position(&self) -> SimPosition {
        let step = self.sim.step().min(self.cfg.sim.session_seconds);
        SimPosition {
            sim_date: self.sim.sim_date(),
            step,
            sim_time: Some(ex11_common::fmt_time(calendar::sim_time(
                &self.cfg.sim,
                self.sim.date(),
                step,
                0,
            ))),
        }
    }

    /// Everything that determines the events (not the speed: pacing only).
    fn config_hash(&self) -> String {
        let p = serde_json::to_string(&self.knobs.gen_params()).unwrap_or_default();
        rng::digest_hex(
            format!(
                "{}\0{}\0{}\0{p}",
                self.opts.config_text,
                self.sim.seed(),
                self.sim.universe()
            )
            .as_bytes(),
        )
    }

    /// The knobs in force: `universe` and `seed` are the running day's until the
    /// next simulated day; the requested values wait in `pending` (DESIGN §6).
    fn effective(&self) -> serde_json::Value {
        let mut k = self.knobs.clone();
        k.universe = self.sim.universe();
        k.seed = self.sim.seed();
        serde_json::to_value(&k).unwrap_or_default()
    }

    fn status(&self, phase: Phase) -> OutRecord {
        let mut pending = serde_json::Map::new();
        if self.knobs.universe != self.sim.universe() {
            pending.insert("universe".into(), self.knobs.universe.into());
        }
        if self.knobs.seed != self.sim.seed() {
            pending.insert("seed".into(), self.knobs.seed.into());
        }
        let rec = StateRecord {
            component: COMPONENT.into(),
            instance: self.opts.instance.clone(),
            updated_at: ex11_common::now(),
            body: StateBody::Status(Status {
                observed_generation: self.generation,
                phase,
                effective: self.effective(),
                config_hash: Some(self.config_hash()),
                position: Some(self.position()),
                checkpoint: self.checkpoint.clone(),
                rates: Some(self.rates.clone()),
                totals: Some(self.stats.totals()),
                pending: if pending.is_empty() {
                    serde_json::Value::Null
                } else {
                    pending.into()
                },
                message: self.control_error.clone(),
                consumer: None,
                crashed_generation: None,
            }),
        };
        output::json_record(
            topics::STATE,
            &keys::status(COMPONENT, &self.opts.instance),
            Some(&rec),
        )
    }

    async fn write(&self, r: OutRecord, wait: bool) -> Result<()> {
        match &self.out {
            Out::Stdout => Ok(()),
            Out::Kafka(k) => k.write(r, wait).await,
        }
    }

    async fn event(&self, kind: &str, details: serde_json::Value) {
        info!(kind, %details, "timeline");
        let e = LabEvent {
            component: COMPONENT.into(),
            instance: self.opts.instance.clone(),
            at: ex11_common::now(),
            kind: kind.into(),
            sim_time: self.position().sim_time,
            details,
        };
        if let Err(err) = self.write(output::event_record(&e), false).await {
            warn!(error = %err, "timeline write failed");
        }
    }

    async fn write_day(&self) -> Result<()> {
        let rec = StateRecord {
            component: COMPONENT.into(),
            instance: self.opts.instance.clone(),
            updated_at: ex11_common::now(),
            body: StateBody::Day(DayState {
                sim_date: self.sim.sim_date(),
                seed: self.sim.seed(),
                universe: self.sim.universe(),
                open_px: self.sim.open_prices().to_vec(),
                segments: self
                    .segments
                    .iter()
                    .map(|(s, p)| Segment {
                        from_step: *s,
                        params: serde_json::to_value(p).unwrap_or_default(),
                    })
                    .collect(),
            }),
        };
        self.write(
            output::json_record(
                topics::STATE,
                &keys::day(COMPONENT, &self.opts.instance),
                Some(&rec),
            ),
            true,
        )
        .await
    }

    /// Publish the day's instruments (and tombstones), record the day, tell the timeline.
    async fn begin_day(&mut self, change: DayChange) -> Result<()> {
        if self.emitting() {
            for id in &change.delisted {
                self.emit_record(self.render.tombstone(id)).await?;
            }
            for i in self.sim.instrument_events() {
                self.emit_record(self.render.instrument(&i)).await?;
                self.stats.instruments.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.write_day().await?;
        self.event("day-started", serde_json::json!({
            "sim_date": self.sim.sim_date(), "universe": self.sim.universe(), "seed": self.sim.seed(),
            "delisted": change.delisted.len(), "reset": change.reset, "config_hash": self.config_hash(),
        }))
        .await;
        Ok(())
    }

    /// False while a backfill computes the days before `--from`.
    fn emitting(&self) -> bool {
        self.opts
            .backfill
            .is_none_or(|(from, _)| self.sim.date() >= from)
    }

    /// Instrument records and tombstones: reliable producer, outside the data windows.
    async fn emit_record(&self, r: OutRecord) -> Result<()> {
        match &self.out {
            Out::Stdout => {
                output::print(&r);
                Ok(())
            }
            Out::Kafka(k) => k.write(r, false).await,
        }
    }

    async fn apply_control(&mut self, view: &ControlView) -> Result<()> {
        if let Some(runs) = &mut self.runs {
            runs.reconcile(&view.runs);
        }
        let Some((generation, spec)) = &view.spec else {
            self.control_error = view.error.clone();
            return Ok(());
        };
        // No shortcut on an unchanged generation: a reset without a generation header
        // (an empty spec) can share its generation with the record it replaces.
        let next = match self.base.apply(spec) {
            Ok(k) => k,
            Err(e) => {
                self.control_error = Some(format!("spec generation {generation} rejected: {e}"));
                warn!(generation, error = %e, "rejected a spec");
                self.generation = *generation;
                return Ok(());
            }
        };
        self.control_error = view.error.clone();
        self.generation = *generation;
        if next == self.knobs {
            return Ok(());
        }
        let old = std::mem::replace(&mut self.knobs, next);
        if old.gen_params() != self.knobs.gen_params() && !self.sim.day_done() {
            self.segments
                .push((self.sim.step(), self.knobs.gen_params()));
            self.write_day().await?;
        }
        self.render.key_mode = self.knobs.key_mode;
        self.render.partitioner = self.knobs.partitioner;
        self.event("spec-applied", serde_json::json!({
            "generation": generation, "effective": self.effective(),
            "pending": { "universe": self.knobs.universe != self.sim.universe(), "seed": self.knobs.seed != self.sim.seed() },
        }))
        .await;
        Ok(())
    }

    async fn poll_control(&mut self) -> Result<()> {
        let view = match &mut self.control {
            Some(rx) if rx.has_changed().unwrap_or(false) => rx.borrow_and_update().clone(),
            _ => return Ok(()),
        };
        self.apply_control(&view).await
    }

    fn emit(&mut self, e: &Emission) -> OutRecord {
        match e {
            Emission::Trade { .. } => self.stats.trades.fetch_add(1, Ordering::Relaxed),
            Emission::Quote { .. } => self.stats.quotes.fetch_add(1, Ordering::Relaxed),
            Emission::Poison { .. } => {
                self.poison_n += 1;
                self.stats.poison.fetch_add(1, Ordering::Relaxed)
            }
        };
        let partitions = |t: &str| match &self.out {
            Out::Kafka(k) => k.partitions(t),
            Out::Stdout => Some(6),
        };
        self.render.emission(
            e,
            topics::TRADES,
            topics::QUOTES,
            self.sim.instruments(),
            partitions,
            self.poison_n,
        )
    }

    /// Close the delivery window: its checkpoint is the last step simulated.
    async fn close_window(&mut self) -> Result<()> {
        if self.sim.step() == 0 {
            return Ok(());
        }
        self.checkpoint = Some(SimPosition {
            sim_date: self.sim.sim_date(),
            step: self.sim.step() - 1,
            sim_time: None,
        });
        let status = self.status(Phase::Running);
        if let Out::Kafka(k) = &mut self.out {
            k.end_window(status).await?;
            let wanted = self
                .knobs
                .producer(Some(format!("ex11.market-sim.{}", self.opts.instance)))?;
            if &wanted != k.settings() {
                k.reconfigure(wanted.clone()).await?;
                self.event("producer-reconfigured", serde_json::json!({
                    "acks": wanted.acks.as_str(), "idempotence": wanted.idempotence, "linger_ms": wanted.linger_ms,
                    "transactional": wanted.transactional_id.is_some(),
                }))
                .await;
            }
        }
        Ok(())
    }

    /// Wait `secs` wall seconds, applying control changes and reporting `phase`.
    async fn idle(&mut self, phase: Phase, secs: u64) -> Result<()> {
        let until = Instant::now().checked_add(Duration::from_secs(secs));
        let mut last_status = Instant::now()
            .checked_sub(Duration::from_secs(3600))
            .unwrap_or_else(Instant::now);
        while until.is_none_or(|u| Instant::now() < u) && !self.shutdown.load(Ordering::Relaxed) {
            self.poll_control().await?;
            if phase == Phase::Stopped && self.knobs.running {
                return Ok(());
            }
            if last_status.elapsed() >= Duration::from_secs(self.cfg.sim.status_interval_s) {
                last_status = Instant::now();
                self.rates = Default::default();
                self.write(self.status(phase), false).await?;
            }
            if let (Some(runs), Some(rx)) = (&mut self.runs, &self.control) {
                runs.reconcile(&rx.borrow().runs);
            }
            tokio::time::sleep(Duration::from_millis(self.cfg.sim.tick_ms)).await;
        }
        Ok(())
    }

    async fn end_day(&mut self) -> Result<()> {
        self.close_window().await?;
        let finished = self.sim.sim_date();
        self.event("day-ended", serde_json::json!({ "sim_date": finished }))
            .await;
        if self
            .opts
            .backfill
            .is_some_and(|(_, to)| self.sim.date() >= to)
        {
            return Ok(());
        }
        self.stats.producing.store(0, Ordering::Relaxed);
        if !self.opts.speed_max && self.emitting() {
            let gap = self.cfg.sim.night_gap_wall_s;
            self.idle(Phase::Night, gap).await?;
        }
        let change = self.sim.next_day(self.knobs.seed, self.knobs.universe)?;
        self.segments = vec![(0, self.knobs.gen_params())];
        self.checkpoint = None;
        self.begin_day(change).await
    }

    pub async fn run(mut self) -> Result<()> {
        let tick = Duration::from_millis(self.cfg.sim.tick_ms);
        let window = Duration::from_millis(self.cfg.sim.window_ms);
        let mut budget = 0.0f64;
        let mut last = Instant::now();
        let mut window_start: Option<Instant> = None;
        let mut steps: u64 = 0;
        let mut meter = (Instant::now(), self.stats.totals());
        let mut buf = Vec::new();
        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                break;
            }
            self.poll_control().await?;
            if !self.knobs.running {
                self.close_window().await?;
                window_start = None;
                self.stats.producing.store(0, Ordering::Relaxed);
                self.event(
                    "stopped",
                    serde_json::json!({ "generation": self.generation }),
                )
                .await;
                self.idle(Phase::Stopped, u64::MAX / 4).await?;
                if self.knobs.running {
                    self.event(
                        "resumed",
                        serde_json::json!({ "generation": self.generation }),
                    )
                    .await;
                }
                last = Instant::now();
                budget = 0.0;
                continue;
            }
            if self.sim.day_done() {
                window_start = None;
                let to = self.opts.backfill.map(|(_, to)| to);
                self.end_day().await?;
                if to.is_some_and(|to| self.sim.date() >= to && self.sim.day_done()) {
                    break;
                }
                last = Instant::now();
                budget = 0.0;
                continue;
            }
            let now = Instant::now();
            let speed_max = self.opts.speed_max || !self.emitting();
            if speed_max {
                budget = 600.0;
            } else {
                budget = (budget + self.knobs.speed * now.duration_since(last).as_secs_f64())
                    .min(self.knobs.speed * 2.0);
            }
            last = now;
            self.stats
                .producing
                .store(u64::from(self.emitting()), Ordering::Relaxed);
            let params = self.knobs.gen_params();
            while budget >= 1.0 && !self.sim.day_done() {
                window_start.get_or_insert_with(Instant::now);
                buf.clear();
                self.sim.step_into(&params, &mut buf);
                if self.emitting() {
                    for e in std::mem::take(&mut buf) {
                        let r = self.emit(&e);
                        match &mut self.out {
                            Out::Stdout => output::print(&r),
                            Out::Kafka(k) => k.send(r).await?,
                        }
                    }
                }
                budget -= 1.0;
                steps += 1;
                self.stats.steps.fetch_add(1, Ordering::Relaxed);
                if self.opts.max_steps.is_some_and(|m| steps >= m) {
                    self.close_window().await?;
                    return self.finish().await;
                }
                if window_start.is_some_and(|w| w.elapsed() >= window) {
                    self.close_window().await?;
                    window_start = None;
                }
            }
            if window_start.is_some_and(|w| w.elapsed() >= window) {
                self.close_window().await?;
                window_start = None;
            }
            if meter.0.elapsed() >= Duration::from_secs(2) {
                let (t, q) = (self.stats.totals(), meter.1.clone());
                let secs = meter.0.elapsed().as_secs_f64();
                self.rates = ex11_common::control::Rates {
                    events_per_s: ((t.trades + t.quotes) - (q.trades + q.quotes)) as f64 / secs,
                    trades_per_s: (t.trades - q.trades) as f64 / secs,
                    quotes_per_s: (t.quotes - q.quotes) as f64 / secs,
                };
                meter = (Instant::now(), t);
                if let (Some(runs), Some(rx)) = (&mut self.runs, &self.control) {
                    runs.reconcile(&rx.borrow().runs);
                }
            }
            if !speed_max {
                tokio::time::sleep(tick.saturating_sub(now.elapsed())).await;
            } else {
                tokio::task::yield_now().await;
            }
        }
        self.close_window().await?;
        self.finish().await
    }

    async fn finish(self) -> Result<()> {
        self.stats.producing.store(0, Ordering::Relaxed);
        self.event(
            "stopped",
            serde_json::json!({ "reason": "exit", "position": self.position() }),
        )
        .await;
        if let Out::Kafka(k) = &self.out {
            k.write(self.status(Phase::Stopped), true).await?;
            k.flush().await.context("final flush")?;
        }
        Ok(())
    }
}

/// The market, its day segments and the checkpoint it resumes after.
type Restoration = (Sim, Vec<(u32, GenParams)>, Option<SimPosition>);

/// Rebuild the market from the day record and the checkpoint (DESIGN §3.1 "Restart").
fn restore(cfg: &Arc<Config>, instance: &str, r: &Restored, knobs: &Knobs) -> Option<Restoration> {
    let day = r.day.as_ref()?;
    let date = NaiveDate::parse_from_str(&day.sim_date, "%Y-%m-%d").ok()?;
    let segments: Vec<(u32, GenParams)> = day
        .segments
        .iter()
        .filter_map(|s| Some((s.from_step, serde_json::from_value(s.params.clone()).ok()?)))
        .collect();
    if segments.is_empty() {
        return None;
    }
    let checkpoint = r
        .status
        .as_ref()
        .and_then(|s| s.checkpoint.clone())
        .filter(|c| c.sim_date == day.sim_date);
    let resume = checkpoint.as_ref().map_or(0, |c| c.step + 1);
    let mut sim = match Sim::restore(cfg.clone(), day.seed, date, &day.open_px, instance) {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, "the day record can't be restored; starting fresh");
            return None;
        }
    };
    let t0 = Instant::now();
    sim.replay(resume, &segments);
    info!(sim_date = %fmt_date(date), resume, ms = t0.elapsed().as_millis(), seed = day.seed, knobs_seed = knobs.seed, "replayed the day");
    Some((sim, segments, checkpoint))
}
