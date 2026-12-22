//! `lake-sink`: Kafka → Parquet on S3 (DESIGN §7.1).
//!
//! Trades (quotes opt-in) land as Parquet under
//! `s3://<bucket>/raw/<topic>/date=<sim_date>/hour=<HH>/<partition>-<first>-<last>.parquet`.
//! Batches close deterministically and an offset is committed only after its
//! batch is uploaded: at-least-once delivery whose replays overwrite the same
//! objects, so the lake is effectively exactly-once. Group `ex11.lake-sink`,
//! cooperative-sticky and static membership (`group.instance.id` = the pod name).
//! The Lab area (key `lake-sink` on `ex11.lab.control.v1`) pauses and resumes it
//! and sets the batch, upload and group settings.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_INSTANCE` | `group.instance.id` and the state key (default `lake-sink-0`) |
//! | `EX11_GROUP` | the consumer group (default `ex11.lake-sink`) |
//! | `EX11_HTTP_ADDR` | `/healthz`, `/readyz`, `/metrics` (off when empty) |
//! | `EX11_RAW_PREFIX` | the lake prefix (default `raw/`); one below it makes a replay (R1): no status record, no DLQ writes |
//! | `EX11_ROTATE_WALL_CLOCK` | `true`: experiment D5's negative control (overlapping objects) |
//! | `EX11_KAFKA_*`, `EX11_OIDC_*` | Kafka (`ex11_common::kafka`) |
//! | `AWS_*`, `EX11_S3_*` | S3 (`ex11_common::s3`) |

mod batch;
mod rows;
mod sink;

use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use clap::Parser;
use ex11_common::control::{
    ConsumerStatus, LakeSinkKnobs, LakeSinkSpec, PartitionStatus, Phase, Rates, Status,
};
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::plane::{self, Reporter};
use tracing::{error, info, warn};

use crate::sink::{COMPONENT, Counters, Shared};

#[derive(Debug, Parser)]
#[command(version, about = "Kafka → Parquet on S3 for the 11-kafka-markets lab")]
struct Cli {
    #[arg(long, env = "EX11_INSTANCE", default_value = "lake-sink-0")]
    instance: String,
    #[arg(long, env = "EX11_GROUP", default_value = "ex11.lake-sink")]
    group: String,
    #[arg(long, env = "EX11_HTTP_ADDR", default_value = "")]
    http: String,
    /// Experiment D5's negative control: close batches on wall-clock age instead of record time.
    #[arg(long, env = "EX11_ROTATE_WALL_CLOCK")]
    rotate_wall_clock: bool,
    /// Write under this prefix instead of `raw/` (it must be below it: the RustFS policy's scope).
    /// A replay next to the running sink: it reports no status and leaves the DLQ alone.
    #[arg(long, env = "EX11_RAW_PREFIX", default_value = ex11_common::lake::RAW_PREFIX, value_parser = raw_prefix)]
    prefix: String,
}

fn raw_prefix(p: &str) -> Result<String, String> {
    if p.starts_with(ex11_common::lake::RAW_PREFIX) && p.ends_with('/') && !p.contains("//") {
        Ok(p.to_owned())
    } else {
        Err(format!("{p:?} must be raw/ or raw/<path>/"))
    }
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
    info!(bootstrap = %env.bootstrap, principal = env.principal(), group = cli.group, "connecting to Kafka");
    let spec_rx = plane::watch_spec::<LakeSinkSpec>(&env, COMPONENT).await?;
    let (knobs, generation, spec_error) = {
        let v = spec_rx.borrow();
        match LakeSinkKnobs::default().apply(&v.spec) {
            Ok(k) => (k, v.generation, v.error.clone()),
            Err(e) => (LakeSinkKnobs::default(), v.generation, Some(e)),
        }
    };
    let reporter = Reporter::new(&env, COMPONENT, &cli.instance)?;
    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    let shared = Shared::new(cli.group.clone(), knobs, generation, events_tx);
    *shared.spec_error.lock().expect("lock") = spec_error;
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

    let s3 = ex11_common::s3::client().await?;
    let bucket = ex11_common::s3::bucket();
    match s3
        .list_objects_v2()
        .bucket(&bucket)
        .prefix(ex11_common::lake::RAW_PREFIX)
        .max_keys(1)
        .send()
        .await
    {
        Ok(_) => info!(bucket, "S3 reachable"),
        Err(e) => {
            warn!(bucket, error = %aws_sdk_s3::error::DisplayErrorContext(&e), "S3 not reachable yet: uploads retry")
        }
    }
    let dlq = env
        .producer(&ProducerSettings {
            acks: Acks::All,
            idempotence: true,
            linger_ms: 20,
            transactional_id: None,
        })?
        .create()
        .context("creating the DLQ producer")?;
    let (batches_tx, batches_rx) = tokio::sync::mpsc::unbounded_channel();
    let uploader = tokio::spawn(
        sink::Uploader {
            s3,
            bucket,
            dlq,
            prefix: cli.prefix.clone(),
            shared: shared.clone(),
        }
        .run(batches_rx),
    );
    let replay = cli.prefix != ex11_common::lake::RAW_PREFIX;
    if !replay {
        tokio::spawn(status_loop(shared.clone(), reporter.clone()));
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
        let (shared, settings) = (
            shared.clone(),
            sink::Settings {
                instance: cli.instance.clone(),
                rotate_wall_clock: cli.rotate_wall_clock,
            },
        );
        tokio::task::spawn_blocking(move || {
            sink::run(env, settings, shared, spec_rx, batches_tx, shutdown)
        })
    };
    let result = consumer.await.context("the consumer thread")?;
    uploader.abort();
    if !replay && let Err(e) = report(&shared, &reporter, Phase::Stopped, Rates::default()).await {
        warn!(error = %e, "final status");
    }
    result
}

fn totals(c: &Counters) -> std::collections::BTreeMap<String, u64> {
    let g = Counters::get;
    [
        ("trades", g(&c.trades)),
        ("quotes", g(&c.quotes)),
        ("poison", g(&c.poison)),
        ("batches", g(&c.batches)),
        ("objects", g(&c.objects)),
        ("rows", g(&c.rows)),
        ("bytes", g(&c.bytes)),
        ("upload_errors", g(&c.upload_errors)),
        ("dropped_batches", g(&c.dropped_batches)),
        ("commits", g(&c.commits)),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect()
}

fn consumer_status(shared: &Shared) -> ConsumerStatus {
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
        totals: totals(&shared.counters),
    }
}

async fn report(shared: &Shared, reporter: &Reporter, phase: Phase, rates: Rates) -> Result<()> {
    let knobs = shared.knobs();
    let message = shared
        .spec_error
        .lock()
        .expect("lock")
        .clone()
        .or_else(|| shared.upload_error.lock().expect("lock").clone())
        .map(|m| m.chars().take(1000).collect());
    reporter
        .status(Status {
            observed_generation: shared.generation.load(Ordering::SeqCst),
            phase,
            effective: serde_json::to_value(&knobs)?,
            config_hash: None,
            position: None,
            checkpoint: None,
            rates: Some(rates),
            totals: None,
            pending: serde_json::Value::Null,
            message,
            consumer: Some(Box::new(consumer_status(shared))),
            crashed_generation: None,
        })
        .await
}

/// A status record every 5 s, and at once after a spec change or a pause.
async fn status_loop(shared: Arc<Shared>, reporter: Reporter) {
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
        } else if !shared.knobs().running {
            Phase::Paused
        } else {
            Phase::Running
        };
        if let Err(e) = report(&shared, &reporter, phase, rates).await {
            warn!(error = %e, "status write failed");
        }
    }
}

fn metrics(shared: &Shared) -> String {
    let mut s = String::new();
    for (name, v) in totals(&shared.counters) {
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
        "upload_queue",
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
    for p in consumer_status(shared).partitions {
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
        .with_state(shared);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
