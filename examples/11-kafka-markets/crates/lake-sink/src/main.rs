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

mod lake;
mod rows;

use anyhow::Result;
use clap::Parser;
use ex11_common::kafka::KafkaEnv;
use ex11_common::lake::RAW_PREFIX;
use ex11_common::sink::{self, Destination, Options};
use tracing::error;

use crate::lake::Lake;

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
    #[arg(long, env = "EX11_RAW_PREFIX", default_value = RAW_PREFIX, value_parser = raw_prefix)]
    prefix: String,
}

fn raw_prefix(p: &str) -> Result<String, String> {
    if p.starts_with(RAW_PREFIX) && p.ends_with('/') && !p.contains("//") {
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
    let env = KafkaEnv::from_env(Lake::COMPONENT)?;
    let options = Options {
        instance: cli.instance,
        group: cli.group,
        http: cli.http,
        rotate_wall_clock: cli.rotate_wall_clock,
        report_status: cli.prefix == RAW_PREFIX,
    };
    let lake = Lake::connect(env.clone(), cli.prefix);
    sink::run(env, options, lake).await
}
