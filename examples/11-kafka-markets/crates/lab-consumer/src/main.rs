//! `lab-consumer`: a deliberately plain, instrumented consumer for the group,
//! backpressure and delivery experiments (DESIGN §7.5). It is the thing you
//! stop, pause, slow down and crash from the Lab area or an experiment script.
//!
//! The StatefulSet runs 8 of them; each starts stopped (in no group). Its spec
//! is key `lab-consumer` (shared) plus key `lab-consumer/<ordinal>` (overrides)
//! on `ex11.lab.control.v1`. It reports status to `ex11.lab.state.v1` and its
//! evidence to the timeline `ex11.lab.events.v1`: assignments (assigned,
//! revoked, lost), commits, and the processed offset ranges, one per partition
//! per second.
//!
//! The container runs a supervisor that runs the consumer as a child process
//! (`lab-consumer worker`). A crash is the child's exit 137: no LeaveGroup, no
//! commit. The supervisor starts a new child a second later, which publishes the
//! crash's evidence file, finds its crash marker (that file, or its status on the
//! state topic) and stays out of the group until the spec changes, so a crash's
//! timing doesn't depend on the kubelet's restart backoff.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_INSTANCE` | the pod name `lab-consumer-<ordinal>`: state key, `client.id`, `group.instance.id` |
//! | `EX11_HTTP_ADDR` | `/healthz`, `/readyz`, `/metrics` (off when empty) |
//! | `EX11_KAFKA_*`, `EX11_OIDC_*` | Kafka (`ex11_common::kafka`) |

mod consume;

use std::fmt::Write;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use clap::{Parser, Subcommand};
use ex11_common::control::{
    ConsumerState, ConsumerStatus, LabConsumerSpec, PartitionStatus, Phase, Rates, StateBody,
    Status, keys,
};
use ex11_common::kafka::KafkaEnv;
use ex11_common::plane::{self, Reporter};
use serde_json::json;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::consume::{COMPONENT, Counters, CrashFile, Out, Shared};

#[derive(Debug, Parser)]
#[command(
    version,
    about = "An instrumented consumer for the 11-kafka-markets lab"
)]
struct Cli {
    #[arg(
        long,
        env = "EX11_INSTANCE",
        default_value = "lab-consumer-0",
        global = true
    )]
    instance: String,
    #[arg(long, env = "EX11_HTTP_ADDR", default_value = "", global = true)]
    http: String,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// The consumer process (the supervisor's child; it can also run alone).
    Worker {
        /// Stop when stdin closes (the supervisor closes it on SIGTERM).
        #[arg(long)]
        parent_stdin: bool,
    },
}

fn main() {
    ex11_common::init_logging();
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let result = match cli.command {
        None => rt.block_on(supervise()),
        Some(Command::Worker { parent_stdin }) => {
            rt.block_on(worker(cli.instance, cli.http, parent_stdin))
        }
    };
    if let Err(e) = result {
        error!("{e:#}");
        std::process::exit(1);
    }
}

// ---------------------------------------------------------------- supervisor

/// Run the worker, start a new one when it exits (1 s after a crash as asked,
/// with a growing backoff after errors), and stop it on SIGTERM by closing its stdin.
async fn supervise() -> Result<()> {
    let exe = std::env::current_exe().context("the supervisor's own path")?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("SIGTERM handler")?;
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut child = tokio::process::Command::new(&exe)
            .args(["worker", "--parent-stdin"])
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("starting the worker")?;
        let stdin = child.stdin.take();
        let started = Instant::now();
        tokio::select! {
            status = child.wait() => {
                let status = status.context("waiting for the worker")?;
                let pause = match status.code() {
                    Some(137) => {
                        info!("the worker crashed as asked (exit 137): starting a new one");
                        Duration::from_secs(1)
                    }
                    code => {
                        if started.elapsed() > Duration::from_secs(60) {
                            backoff = Duration::from_secs(1);
                        }
                        warn!(?code, backoff_s = backoff.as_secs(), "the worker exited: starting a new one");
                        let b = backoff;
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                        b
                    }
                };
                drop(stdin);
                tokio::time::sleep(pause).await;
            }
            _ = term.recv() => {
                info!("SIGTERM: stopping the worker");
                drop(stdin);
                if tokio::time::timeout(Duration::from_secs(25), child.wait()).await.is_err() {
                    warn!("the worker didn't stop in 25 s: killing it");
                    let _ = child.kill().await;
                }
                return Ok(());
            }
        }
    }
}

// ---------------------------------------------------------------- worker

fn ordinal(instance: &str) -> Result<u32> {
    instance
        .rsplit('-')
        .next()
        .and_then(|n| n.parse().ok())
        .with_context(|| format!("instance {instance} doesn't end in -<ordinal>"))
}

async fn worker(instance: String, http: String, parent_stdin: bool) -> Result<()> {
    let n = ordinal(&instance)?;
    let env = KafkaEnv::from_env(COMPONENT)?;
    info!(bootstrap = %env.bootstrap, principal = env.principal(), instance, "connecting to Kafka");
    // One-shot actions already done (a crash): this instance's status record, and
    // the evidence file of a crash the previous worker couldn't publish.
    let reported = match plane::read_state(&env, &keys::status(COMPONENT, &instance)).await? {
        Some(r) => match r.body {
            StateBody::Status(s) => s.crashed_generation,
            _ => None,
        },
        None => None,
    };
    let reporter = Reporter::new(&env, COMPONENT, &instance)?;
    let crashed = reported.max(publish_crash(&reporter, &instance).await);
    let spec_rx = plane::watch_keys::<LabConsumerSpec>(
        &env,
        COMPONENT,
        vec![keys::spec(COMPONENT), keys::instance(COMPONENT, n)],
    )
    .await?;
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let shared = Shared::new(&instance, out_tx, crashed);
    tokio::spawn(timeline(shared.clone(), reporter.clone(), out_rx));
    tokio::spawn(status_loop(shared.clone(), reporter.clone()));
    if !http.is_empty() {
        let s = shared.clone();
        tokio::spawn(async move {
            if let Err(e) = serve(http, s).await {
                error!("http listener: {e:#}");
            }
        });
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
    if parent_stdin {
        let flag = shutdown.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 64];
            while matches!(std::io::stdin().read(&mut buf), Ok(n) if n > 0) {}
            info!("the supervisor closed stdin: shutting down");
            flag.store(true, Ordering::SeqCst);
        });
    }
    let consumer = {
        let shared = shared.clone();
        tokio::task::spawn_blocking(move || consume::run(env, shared, spec_rx, shutdown))
    };
    let result = consumer.await.context("the consumer thread")?;
    // Dropping the runtime would cancel the timeline task and purge its producer's queue:
    // the last ranges and the `stopped` event would be lost (a false gap, no release).
    if tokio::time::timeout(Duration::from_secs(10), shared.drain())
        .await
        .is_err()
    {
        warn!("the timeline wasn't written within 10 s");
    }
    if let Err(e) = report(&shared, &reporter, Rates::default()).await {
        warn!(error = %e, "final status");
    }
    result
}

/// The processed ranges since the last flush, one `processed` event each. They
/// stay on the in-flight list until written, so a crash meanwhile keeps them.
async fn flush_ranges(shared: &Shared, reporter: &Reporter) {
    for (id, r) in shared.take_ranges() {
        reporter
            .event(
                "processed",
                json!({"group": r.group, "topic": r.topic, "partition": r.partition,
                       "first": r.first, "last": r.last, "records": r.records, "session": r.session}),
            )
            .await;
        shared.written(id);
    }
}

/// Publish the evidence a crash left in its file (in order, at their times) and
/// delete the file; the crash's generation.
async fn publish_crash(reporter: &Reporter, instance: &str) -> Option<u64> {
    let path = CrashFile::path(instance);
    let bytes = std::fs::read(&path).ok()?;
    let file: CrashFile = match serde_json::from_slice(&bytes) {
        Ok(f) => f,
        Err(e) => {
            warn!(error = %e, path = %path.display(), "unreadable crash file: dropped");
            let _ = std::fs::remove_file(&path);
            return None;
        }
    };
    info!(
        generation = file.generation,
        events = file.events.len(),
        "publishing the last crash's evidence"
    );
    for (kind, at, details) in file.events {
        reporter.event_at(&kind, at, details).await;
    }
    let _ = std::fs::remove_file(&path);
    Some(file.generation)
}

/// Writes the timeline in order: the consumer thread's events, and each second
/// the processed ranges.
async fn timeline(shared: Arc<Shared>, reporter: Reporter, mut rx: mpsc::UnboundedReceiver<Out>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            msg = rx.recv() => match msg {
                None => return,
                Some(Out::Event(kind, details)) => {
                    // Ranges before a revoke or a stop belong before it on the timeline.
                    if matches!(kind.as_str(), "revoked" | "lost" | "stopped" | "leaving" | "committed") {
                        flush_ranges(&shared, &reporter).await;
                    }
                    reporter.event(&kind, details).await;
                }
                Some(Out::Drain(done)) => {
                    flush_ranges(&shared, &reporter).await;
                    let _ = done.send(());
                }
            },
            _ = tick.tick() => flush_ranges(&shared, &reporter).await,
        }
    }
}

fn phase(shared: &Shared) -> Phase {
    let k = shared.knobs();
    if !shared.ready.load(Ordering::SeqCst) {
        Phase::Starting
    } else if k.state == ConsumerState::Crashed
        || shared.crashed_generation() == Some(shared.generation.load(Ordering::SeqCst))
    {
        Phase::Crashed
    } else if !shared.in_group.load(Ordering::SeqCst) {
        if k.state == ConsumerState::Stopped {
            Phase::Stopped
        } else {
            Phase::Error
        }
    } else if shared.paused.load(Ordering::SeqCst) {
        Phase::Paused
    } else {
        Phase::Running
    }
}

fn totals(c: &Counters) -> std::collections::BTreeMap<String, u64> {
    let g = Counters::get;
    [
        ("records", g(&c.records)),
        ("commits", g(&c.commits)),
        ("commit_errors", g(&c.commit_errors)),
        ("rebalances", g(&c.rebalances)),
        ("poll_errors", g(&c.poll_errors)),
        ("produced", g(&c.produced)),
        ("transactions", g(&c.transactions)),
        ("aborted", g(&c.aborted)),
        ("joins", g(&c.joins)),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect()
}

fn consumer_status(shared: &Shared) -> Option<ConsumerStatus> {
    if !shared.in_group.load(Ordering::SeqCst) {
        return None;
    }
    let stats = shared.stats.lock().expect("stats lock").clone();
    let known = |v: i64| (v >= 0).then_some(v);
    let partitions: Vec<PartitionStatus> = shared
        .held()
        .into_iter()
        .map(|(t, p)| {
            let s = stats.get(&(t.clone(), p));
            PartitionStatus {
                topic: t,
                partition: p,
                position: s.and_then(|s| known(s.position)),
                committed: s.and_then(|s| known(s.committed)),
                high: s.and_then(|s| known(s.high)),
                lag: s.and_then(|s| known(s.lag)),
                batch_first: None,
                batch_records: None,
            }
        })
        .collect();
    Some(ConsumerStatus {
        group: Some(shared.knobs().group),
        protocol: shared.protocol.read().expect("protocol lock").clone(),
        paused: shared.paused.load(Ordering::SeqCst),
        backpressure: false,
        lag: partitions.iter().filter_map(|p| p.lag).sum(),
        partitions,
        totals: totals(&shared.counters),
    })
}

async fn report(shared: &Shared, reporter: &Reporter, rates: Rates) -> Result<()> {
    let phase = phase(shared);
    let generation = shared.generation.load(Ordering::SeqCst);
    let message = shared
        .spec_error()
        .or_else(|| shared.last_error())
        .or_else(|| {
            (phase == Phase::Crashed && shared.crashed_generation() == Some(generation)).then(|| {
                format!("crashed as asked at generation {generation} (exit 137, without leaving the group); out of the group until the next change")
            })
        })
        .map(|m| m.chars().take(1000).collect());
    reporter
        .status(Status {
            observed_generation: generation,
            phase,
            effective: serde_json::to_value(shared.knobs())?,
            config_hash: None,
            position: None,
            checkpoint: None,
            rates: Some(rates),
            totals: None,
            pending: serde_json::Value::Null,
            message,
            consumer: consumer_status(shared).map(Box::new),
            crashed_generation: shared.crashed_generation(),
        })
        .await
}

/// A status record every 2 s in a group (10 s out of one), and at once after a change.
async fn status_loop(shared: Arc<Shared>, reporter: Reporter) {
    let mut last = (Instant::now(), Counters::get(&shared.counters.records));
    loop {
        let every = if shared.in_group.load(Ordering::SeqCst) {
            Duration::from_secs(2)
        } else {
            Duration::from_secs(10)
        };
        tokio::select! {
            _ = tokio::time::sleep(every) => {}
            _ = shared.changed.notified() => {}
        }
        let now = (Instant::now(), Counters::get(&shared.counters.records));
        let dt = now.0.duration_since(last.0).as_secs_f64().max(0.001);
        let rate = (now.1 - last.1) as f64 / dt;
        last = now;
        let rates = Rates {
            events_per_s: rate,
            trades_per_s: 0.0,
            quotes_per_s: 0.0,
        };
        if let Err(e) = report(&shared, &reporter, rates).await {
            warn!(error = %e, "status write failed");
        }
    }
}

fn metrics(shared: &Shared) -> String {
    let mut s = String::new();
    for (name, v) in totals(&shared.counters) {
        let _ = writeln!(
            s,
            "# TYPE ex11_lab_consumer_{name}_total counter\nex11_lab_consumer_{name}_total {v}"
        );
    }
    let _ = writeln!(
        s,
        "# TYPE ex11_lab_consumer_in_group gauge\nex11_lab_consumer_in_group {}",
        i64::from(shared.in_group.load(Ordering::SeqCst))
    );
    let _ = writeln!(s, "# TYPE ex11_lab_consumer_lag gauge");
    for p in consumer_status(shared)
        .map(|c| c.partitions)
        .unwrap_or_default()
    {
        if let Some(lag) = p.lag {
            let _ = writeln!(
                s,
                "ex11_lab_consumer_lag{{topic=\"{}\",partition=\"{}\"}} {lag}",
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

#[cfg(test)]
mod tests {
    #[test]
    fn the_ordinal_is_the_pod_names_suffix() {
        assert_eq!(super::ordinal("lab-consumer-7").unwrap(), 7);
        assert!(super::ordinal("lab-consumer").is_err());
    }
}
