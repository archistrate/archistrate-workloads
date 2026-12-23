//! `ch-sink`: Kafka → ClickHouse (DESIGN §7.6), the example's own consumer next to
//! ClickHouse's Kafka engine.
//!
//! Trades land in `trades_consumer`. It is lake-sink's framework
//! (`ex11_common::sink`) with another destination: batches close
//! deterministically, each is one INSERT with a deduplication token, and an
//! offset is committed only after its INSERT. Group `ex11.ch-sink`, static
//! membership. The Lab area (key `ch-sink` on `ex11.lab.control.v1`) pauses it and
//! sets the batch, insert and group settings.
//!
//! `ch-sink schema apply [--connect]|drop|list|repair` manages the tables, as the database's owner.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_INSTANCE` | `group.instance.id` and the state key (default `ch-sink-0`) |
//! | `EX11_GROUP` | the consumer group (default `ex11.ch-sink`) |
//! | `EX11_HTTP_ADDR` | `/healthz`, `/readyz`, `/metrics` (off when empty) |
//! | `EX11_KAFKA_*`, `EX11_OIDC_*` | Kafka (`ex11_common::kafka`) |
//! | `EX11_CH_*` | ClickHouse (`client.rs`) |

mod client;
mod schema;
mod table;

use anyhow::Result;
use clap::{Parser, Subcommand};
use ex11_common::kafka::KafkaEnv;
use ex11_common::sink::{self, Destination, Options};
use tracing::error;

use crate::table::ClickHouse;

#[derive(Debug, Parser)]
#[command(version, about = "Kafka → ClickHouse for the 11-kafka-markets lab")]
struct Cli {
    #[arg(long, env = "EX11_INSTANCE", default_value = "ch-sink-0")]
    instance: String,
    #[arg(long, env = "EX11_GROUP", default_value = "ex11.ch-sink")]
    group: String,
    #[arg(long, env = "EX11_HTTP_ADDR", default_value = "")]
    http: String,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Create, drop or list the example's tables and views.
    Schema {
        #[arg(value_enum)]
        action: schema::Action,
        /// `apply`: also the tables of the Kafka Connect path (`sql/connect.sql`).
        #[arg(long)]
        connect: bool,
    },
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
    if let Some(Cmd::Schema { action, connect }) = cli.cmd {
        return schema::run(action, connect).await;
    }
    let env = KafkaEnv::from_env(ClickHouse::COMPONENT)?;
    let table = ClickHouse::new(client::from_env()?, cli.instance.clone());
    let options = Options {
        instance: cli.instance,
        group: cli.group,
        http: cli.http,
        rotate_wall_clock: false,
        report_status: true,
    };
    sink::run(env, options, async { Ok(table) }).await
}
