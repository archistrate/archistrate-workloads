//! `market-sim`: the 11-kafka-markets generator (DESIGN §3.1).
//!
//! ```text
//! market-sim --sink stdout --max-steps 60                 # one simulated minute as JSON lines
//! market-sim --sink stdout --from 2026-01-05 --to 2026-01-05 --speed max   # backfill a day
//! market-sim --sink kafka                                 # in-cluster: control topic + state
//! ```
//! With `--sink kafka` the Kafka settings come from `EX11_*` variables
//! (`ex11_common::kafka`); the live spec comes from `ex11.lab.control.v1`.

mod engine;
mod output;
mod plane;
mod runs;
mod stats;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, bail};
use chrono::NaiveDate;
use clap::{Parser, ValueEnum};
use ex11_common::control::{Delivery, KeyMode, MarketSimSpec, Partitioner};
use ex11_common::kafka::KafkaEnv;
use market_sim::config::{Config, DEFAULT_TOML};
use tracing::{error, info};

use crate::engine::{Engine, Options, Out};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum SinkKind {
    Stdout,
    Kafka,
}

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Deterministic market-data generator for the 11-kafka-markets lab"
)]
struct Cli {
    /// Where records go.
    #[arg(long, value_enum, default_value = "stdout", env = "EX11_SINK")]
    sink: SinkKind,
    /// Stable instance name: producer_id, transactional.id suffix, state keys.
    #[arg(long, default_value = "market-sim-0", env = "EX11_INSTANCE")]
    instance: String,
    /// A config file instead of the built-in Git defaults (config/default.toml).
    #[arg(long, env = "EX11_CONFIG")]
    config: Option<PathBuf>,
    /// Don't read the control topic or restore from the state topic (Kafka sink only).
    #[arg(long)]
    no_control: bool,
    #[arg(long, env = "EX11_SEED")]
    seed: Option<u64>,
    #[arg(long, env = "EX11_UNIVERSE")]
    universe: Option<u32>,
    /// Simulated seconds per wall second (1-60), or `max` (no pacing, no night gap).
    #[arg(long, env = "EX11_SPEED")]
    speed: Option<String>,
    /// Events per wall second at the reference speed (10x).
    #[arg(long, env = "EX11_RATE")]
    rate: Option<f64>,
    #[arg(long, value_parser = parse_delivery)]
    delivery: Option<Delivery>,
    #[arg(long)]
    linger_ms: Option<u32>,
    #[arg(long, value_parser = parse_key_mode)]
    key_mode: Option<KeyMode>,
    #[arg(long, value_parser = parse_partitioner)]
    partitioner: Option<Partitioner>,
    /// Backfill from this simulated date (whole days, as fast as possible, then exit).
    #[arg(long, requires = "to")]
    from: Option<NaiveDate>,
    #[arg(long, requires = "from")]
    to: Option<NaiveDate>,
    /// Stop after this many simulated seconds.
    #[arg(long)]
    max_steps: Option<u64>,
    /// Health and metrics listener (`/healthz`, `/readyz`, `/metrics`); off when empty.
    #[arg(long, env = "EX11_HTTP_ADDR", default_value = "")]
    http: String,
    /// CloudEvents `ce_source` prefix.
    #[arg(
        long,
        env = "EX11_CE_SOURCE_PREFIX",
        default_value = "/ex-11-kafka-markets"
    )]
    source_prefix: String,
}

fn parse_enum<T: serde::de::DeserializeOwned>(s: &str) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::String(s.into())).map_err(|e| e.to_string())
}
fn parse_delivery(s: &str) -> Result<Delivery, String> {
    parse_enum(s)
}
fn parse_key_mode(s: &str) -> Result<KeyMode, String> {
    parse_enum(s)
}
fn parse_partitioner(s: &str) -> Result<Partitioner, String> {
    parse_enum(s)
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
    let cfg = Arc::new(Config::load(cli.config.as_deref())?);
    let config_text = match &cli.config {
        Some(p) => std::fs::read_to_string(p)?,
        None => DEFAULT_TOML.to_owned(),
    };
    let speed_max = cli.speed.as_deref() == Some("max") || cli.from.is_some();
    let speed = match cli.speed.as_deref() {
        None | Some("max") => None,
        Some(s) => Some(s.parse::<f64>().context("--speed is a number or `max`")?),
    };
    let overrides = MarketSimSpec {
        seed: cli.seed,
        universe: cli.universe,
        speed,
        rate: cli.rate,
        delivery: cli.delivery,
        linger_ms: cli.linger_ms,
        key_mode: cli.key_mode,
        partitioner: cli.partitioner,
        ..Default::default()
    };
    let base = cfg.knobs.apply(&overrides)?;
    let backfill = match (cli.from, cli.to) {
        (Some(f), Some(t)) if f > t => bail!("--from is after --to"),
        (Some(f), Some(_)) if f < cfg.sim.start_date => {
            bail!("--from is before start_date {}", cfg.sim.start_date)
        }
        (Some(f), Some(t)) => Some((f, t)),
        _ => None,
    };
    let stats = Arc::new(stats::Stats::default());
    if !cli.http.is_empty() {
        let (addr, s) = (cli.http.clone(), stats.clone());
        tokio::spawn(async move {
            if let Err(e) = stats::serve(addr, s).await {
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
            flag.store(true, Ordering::Relaxed);
        });
    }
    let opts = Options {
        instance: cli.instance.clone(),
        source_prefix: cli.source_prefix.clone(),
        config_text,
        max_steps: cli.max_steps,
        backfill,
        speed_max,
    };
    let engine = match cli.sink {
        SinkKind::Stdout => {
            Engine::start(
                cfg,
                opts,
                base,
                Out::Stdout,
                stats,
                None,
                Default::default(),
                None,
                shutdown,
            )
            .await?
        }
        SinkKind::Kafka => {
            let env = KafkaEnv::from_env("market-sim")?;
            info!(bootstrap = %env.bootstrap, principal = env.principal(), "connecting to Kafka");
            let (control, restored) = if cli.no_control || backfill.is_some() {
                (None, Default::default())
            } else {
                (
                    Some(plane::control_reader(&env).await?),
                    plane::load_state(&env, &cli.instance).await?,
                )
            };
            // The producer starts in the effective delivery mode (the engine reports an invalid spec).
            let effective = control
                .as_ref()
                .and_then(|rx| {
                    rx.borrow()
                        .spec
                        .as_ref()
                        .and_then(|(_, s)| base.apply(s).ok())
                })
                .unwrap_or_else(|| base.clone());
            let settings = effective.producer(Some(format!("ex11.market-sim.{}", cli.instance)))?;
            let out = output::KafkaOut::new(env.clone(), settings, stats.clone()).await?;
            let runs = control.as_ref().map(|_| {
                runs::Runs::new(
                    cfg.clone(),
                    env.clone(),
                    &cli.instance,
                    &cli.source_prefix,
                    out.ctl(),
                    stats.clone(),
                    restored.runs.clone(),
                )
            });
            Engine::start(
                cfg,
                opts,
                base,
                Out::Kafka(Box::new(out)),
                stats,
                control,
                restored,
                runs,
                shutdown,
            )
            .await?
        }
    };
    engine.run().await
}
