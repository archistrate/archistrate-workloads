//! A sink as a process: spec, status, timeline, HTTP (`/healthz`, `/readyz`,
//! `/metrics`), the consumer thread and the writer.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use tracing::{error, info, warn};

use super::consumer::{self, Counters, Effective, Shared};
use super::writer::Writer;
use super::{Destination, Names, SinkKnobs};
use crate::control::{ConsumerStatus, PartitionStatus, Phase, Rates, Status};
use crate::kafka::KafkaEnv;
use crate::plane::{self, Reporter};

pub struct Options {
    /// `group.instance.id` and the state key.
    pub instance: String,
    pub group: String,
    /// The HTTP listen address; empty = off.
    pub http: String,
    /// D5's negative control: close batches on wall-clock age instead of record time.
    pub rotate_wall_clock: bool,
    /// Publish status records. A replay next to the running sink doesn't.
    pub report_status: bool,
}

/// Run the sink until SIGTERM. `destination` is awaited once `/healthz` is up.
pub async fn run<D: Destination>(
    env: KafkaEnv,
    options: Options,
    destination: impl Future<Output = Result<D>>,
) -> Result<()> {
    info!(bootstrap = %env.bootstrap, principal = env.principal(), group = options.group, "connecting to Kafka");
    let spec_rx = plane::watch_spec::<<D::Knobs as SinkKnobs>::Spec>(&env, D::COMPONENT).await?;
    let (knobs, generation, spec_error) = {
        let v = spec_rx.borrow();
        match D::Knobs::default().apply(&v.spec) {
            Ok(k) => (k, v.generation, v.error.clone()),
            Err(e) => (D::Knobs::default(), v.generation, Some(e)),
        }
    };
    let reporter = Reporter::new(&env, D::COMPONENT, &options.instance)?;
    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    let shared = Shared::new(
        options.group.clone(),
        Effective::of(&knobs),
        generation,
        events_tx,
    );
    *shared.spec_error.lock().expect("lock") = spec_error;
    *shared.counters.extra.lock().expect("lock") = D::COUNTS.iter().map(|n| (*n, 0)).collect();
    {
        let reporter = reporter.clone();
        tokio::spawn(async move {
            while let Some((kind, details)) = events_rx.recv().await {
                reporter.event(&kind, details).await;
            }
        });
    }
    if !options.http.is_empty() {
        let (addr, s) = (options.http.clone(), shared.clone());
        tokio::spawn(async move {
            if let Err(e) = serve(addr, s, &D::NAMES).await {
                error!("http listener: {e:#}");
            }
        });
    }

    let (batches_tx, batches_rx) = tokio::sync::mpsc::unbounded_channel();
    let writer = tokio::spawn(
        Writer {
            destination: destination.await?,
            shared: shared.clone(),
        }
        .run(batches_rx),
    );
    if options.report_status {
        tokio::spawn(status_loop(shared.clone(), reporter.clone(), &D::NAMES));
    }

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
    let consumer = {
        let shared = shared.clone();
        let settings = consumer::Settings {
            instance: options.instance.clone(),
            rotate_wall_clock: options.rotate_wall_clock,
        };
        tokio::task::spawn_blocking(move || {
            consumer::run::<D::Knobs, D::Rows>(env, settings, shared, spec_rx, batches_tx, shutdown)
        })
    };
    let result = consumer.await.context("the consumer thread")?;
    writer.abort();
    if options.report_status
        && let Err(e) = report(
            &shared,
            &reporter,
            &D::NAMES,
            Phase::Stopped,
            Rates::default(),
        )
        .await
    {
        warn!(error = %e, "final status");
    }
    result
}

fn totals(c: &Counters, names: &Names) -> BTreeMap<String, u64> {
    let g = Counters::get;
    let extra = c.extra.lock().expect("lock").clone();
    [
        ("trades", g(&c.trades)),
        ("quotes", g(&c.quotes)),
        ("poison", g(&c.poison)),
        ("batches", g(&c.batches)),
        ("rows", g(&c.rows)),
        ("bytes", g(&c.bytes)),
        (names.errors, g(&c.write_errors)),
        ("dropped_batches", g(&c.dropped_batches)),
        ("commits", g(&c.commits)),
    ]
    .into_iter()
    .chain(extra)
    .map(|(k, v)| (k.to_owned(), v))
    .collect()
}

fn consumer_status(shared: &Shared, names: &Names) -> ConsumerStatus {
    let stats = shared.stats.lock().expect("lock").clone();
    let open = shared.open.lock().expect("lock").clone();
    let known = |v: i64| (v >= 0).then_some(v);
    let partitions: Vec<PartitionStatus> = shared
        .assigned
        .lock()
        .expect("lock")
        .iter()
        .map(|(t, p)| {
            let s = stats.get(&(t.clone(), *p));
            let o = open.iter().find(|(ot, op, ..)| ot == t && op == p);
            PartitionStatus {
                topic: t.clone(),
                partition: *p,
                position: s.and_then(|s| known(s.position)),
                committed: s.and_then(|s| known(s.committed)),
                high: s.and_then(|s| known(s.high)),
                lag: s.and_then(|s| known(s.lag)),
                batch_first: o.map(|o| o.2),
                batch_records: o.map(|o| o.3),
            }
        })
        .collect();
    ConsumerStatus {
        group: Some(shared.group.clone()),
        protocol: shared.protocol.read().expect("lock").clone(),
        paused: shared.paused.load(Ordering::SeqCst),
        backpressure: shared.backpressure.load(Ordering::SeqCst),
        lag: partitions.iter().filter_map(|p| p.lag).sum(),
        partitions,
        totals: totals(&shared.counters, names),
    }
}

async fn report(
    shared: &Shared,
    reporter: &Reporter,
    names: &Names,
    phase: Phase,
    rates: Rates,
) -> Result<()> {
    let message = shared
        .spec_error
        .lock()
        .expect("lock")
        .clone()
        .or_else(|| shared.write_error.lock().expect("lock").clone())
        .map(|m| m.chars().take(1000).collect());
    reporter
        .status(Status {
            observed_generation: shared.generation.load(Ordering::SeqCst),
            phase,
            effective: shared.settings().json,
            config_hash: None,
            position: None,
            checkpoint: None,
            rates: Some(rates),
            totals: None,
            pending: serde_json::Value::Null,
            message,
            consumer: Some(Box::new(consumer_status(shared, names))),
            crashed_generation: None,
        })
        .await
}

/// A status record every 5 s, and at once after a spec change or a pause.
async fn status_loop(shared: Arc<Shared>, reporter: Reporter, names: &'static Names) {
    let c = &shared.counters;
    let mut last = (
        Instant::now(),
        Counters::get(&c.trades),
        Counters::get(&c.quotes),
        Counters::get(&c.poison),
    );
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            _ = shared.changed.notified() => {}
        }
        let now = (
            Instant::now(),
            Counters::get(&c.trades),
            Counters::get(&c.quotes),
            Counters::get(&c.poison),
        );
        let dt = now.0.duration_since(last.0).as_secs_f64().max(0.001);
        let (t, q, p) = (
            (now.1 - last.1) as f64 / dt,
            (now.2 - last.2) as f64 / dt,
            (now.3 - last.3) as f64 / dt,
        );
        last = now;
        let rates = Rates {
            events_per_s: t + q + p,
            trades_per_s: t,
            quotes_per_s: q,
        };
        let phase = if !shared.ready.load(Ordering::SeqCst) {
            Phase::Starting
        } else if !shared.settings().flow.running {
            Phase::Paused
        } else {
            Phase::Running
        };
        if let Err(e) = report(&shared, &reporter, names, phase, rates).await {
            warn!(error = %e, "status write failed");
        }
    }
}

fn metrics(shared: &Shared, names: &Names) -> String {
    let mut s = String::new();
    for (name, v) in totals(&shared.counters, names) {
        let _ = writeln!(
            s,
            "# TYPE ex11_sink_{name}_total counter\nex11_sink_{name}_total {v}"
        );
    }
    let gauge = |s: &mut String, name: &str, v: i64| {
        let _ = writeln!(s, "# TYPE ex11_sink_{name} gauge\nex11_sink_{name} {v}");
    };
    gauge(
        &mut s,
        names.queue,
        shared.queued.load(Ordering::SeqCst) as i64,
    );
    gauge(
        &mut s,
        "paused",
        i64::from(shared.paused.load(Ordering::SeqCst)),
    );
    gauge(
        &mut s,
        "backpressure",
        i64::from(shared.backpressure.load(Ordering::SeqCst)),
    );
    let _ = writeln!(s, "# TYPE ex11_sink_lag gauge");
    for p in consumer_status(shared, names).partitions {
        if let Some(lag) = p.lag {
            let _ = writeln!(
                s,
                "ex11_sink_lag{{topic=\"{}\",partition=\"{}\"}} {lag}",
                p.topic, p.partition
            );
        }
    }
    s
}

async fn serve(addr: String, shared: Arc<Shared>, names: &'static Names) -> Result<()> {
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
            get(move |State(s): State<Arc<Shared>>| async move { metrics(&s, names) }),
        )
        .with_state(shared);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
