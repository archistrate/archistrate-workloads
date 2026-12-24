//! `waker serve` is the service. The other commands are for verify.sh, which runs them
//! as Jobs with their own identities.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::{Value, json};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;
use waker::agent::{Agent, short};
use waker::dlq::{KafkaDeadLetters, cloud_event};
use waker::event::{ALERT_TYPE, AlertData, Severity};
use waker::kafka::{IdentityArgs, KafkaArgs, producer, reader};
use waker::server::app;
use waker::token::{TokenSource, chain};

#[derive(Parser)]
#[command(about = "Wakes one agent for each event, at most once")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the Sensor's calls.
    Serve(Serve),
    /// Publish an alert, `copies` times with the same CloudEvents id.
    Publish(Publish),
    /// Print the dead letters with these keys, one JSON line each. Fails if one is missing.
    DeadLetters(DeadLetters),
    /// Call a route with this identity and print each HTTP status. The body asks for a
    /// task that doesn't exist, so an accepted call starts no agent run.
    Probe(Probe),
}

#[derive(Args)]
struct Serve {
    #[arg(long, env = "WAKER_HTTP_ADDR", default_value = "0.0.0.0:8080")]
    addr: String,
    /// The agent's route on agentgateway.
    #[arg(long, env = "WAKER_AGENT_URL")]
    agent_url: String,
    /// Seconds to wait for a run. Below the route's own timeout.
    #[arg(long, env = "WAKER_AGENT_TIMEOUT", default_value_t = 290)]
    agent_timeout: u64,
    #[arg(long, env = "WAKER_DEAD_LETTER_TOPIC")]
    dead_letter_topic: String,
    #[command(flatten)]
    kafka: KafkaArgs,
    #[command(flatten)]
    identity: IdentityArgs,
}

#[derive(Args)]
struct Publish {
    #[arg(long)]
    topic: String,
    #[arg(long)]
    id: String,
    #[arg(long, default_value = "/ex-07-ambient-agent/verify")]
    source: String,
    #[arg(long, default_value = "KafkaUnderReplicatedPartitions")]
    alert: String,
    #[arg(
        long,
        default_value = "3 partitions of topic orders are under-replicated"
    )]
    summary: String,
    #[arg(long, default_value_t = 1)]
    copies: u32,
    /// Send this text as the value instead of an alert.
    #[arg(long)]
    raw: Option<String>,
    #[command(flatten)]
    kafka: KafkaArgs,
    #[command(flatten)]
    identity: IdentityArgs,
}

#[derive(Args)]
struct DeadLetters {
    #[arg(long)]
    topic: String,
    #[arg(long, value_delimiter = ',', required = true)]
    ids: Vec<String>,
    /// Seconds to wait for all of them.
    #[arg(long, default_value_t = 60)]
    wait: u64,
    #[arg(long, default_value = "ex07.lab.reader")]
    group: String,
    #[command(flatten)]
    kafka: KafkaArgs,
    #[command(flatten)]
    identity: IdentityArgs,
}

#[derive(Args)]
struct Probe {
    #[arg(long)]
    url: String,
    #[arg(long, default_value_t = 1)]
    times: u32,
    /// Send no token.
    #[arg(long)]
    anonymous: bool,
    #[command(flatten)]
    identity: IdentityArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Serve(args) => serve(args).await,
        Command::Publish(args) => publish(args).await,
        Command::DeadLetters(args) => tokio::task::spawn_blocking(|| dead_letters(args)).await?,
        Command::Probe(args) => probe(args).await,
    }
}

fn token_source(identity: &IdentityArgs) -> Result<TokenSource> {
    Ok(TokenSource::new(
        identity.http()?,
        identity.token_endpoint.clone(),
        identity.client_id.clone(),
        identity.client_secret.clone(),
    ))
}

async fn serve(args: Serve) -> Result<()> {
    let agent = Agent::new(
        args.agent_url,
        Duration::from_secs(args.agent_timeout),
        token_source(&args.identity)?,
    )?;
    let dead_letters = KafkaDeadLetters {
        producer: producer(&args.kafka, &args.identity)?.create()?,
        topic: args.dead_letter_topic,
    };
    let listener = tokio::net::TcpListener::bind(&args.addr)
        .await
        .with_context(|| format!("listen on {}", args.addr))?;
    let mut sigterm = signal(SignalKind::terminate())?;
    tracing::info!(addr = args.addr, "listening");
    axum::serve(listener, app(agent, dead_letters))
        .with_graceful_shutdown(async move {
            sigterm.recv().await;
        })
        .await?;
    Ok(())
}

async fn publish(args: Publish) -> Result<()> {
    let producer: FutureProducer = producer(&args.kafka, &args.identity)?.create()?;
    let now = chrono::Utc::now().to_rfc3339();
    let value = match args.raw {
        Some(raw) => raw,
        None => serde_json::to_string(&AlertData {
            alert: args.alert,
            severity: Severity::Warning,
            summary: args.summary,
            producer_id: args.identity.client_id,
            seq: 0,
            event_time: now.clone(),
            ingest_time: now,
        })?,
    };
    for _ in 0..args.copies {
        let record = FutureRecord::to(&args.topic)
            .key(&args.id)
            .payload(&value)
            .headers(cloud_event(&args.id, &args.source, ALERT_TYPE));
        let delivery = producer
            .send(record, Duration::from_secs(20))
            .await
            .map_err(|(e, _)| match producer.client().fatal_error() {
                // An idempotent producer without Write: the delivery says only "purged".
                Some((_, reason)) => anyhow::anyhow!("{e}: {reason}"),
                None => e.into(),
            })
            .with_context(|| format!("publish to {}", args.topic))?;
        println!(
            "{}",
            json!({"id": args.id, "partition": delivery.partition, "offset": delivery.offset})
        );
    }
    Ok(())
}

fn dead_letters(args: DeadLetters) -> Result<()> {
    let consumer: BaseConsumer = reader(&args.kafka, &args.identity, &args.group)?.create()?;
    let metadata = consumer.fetch_metadata(Some(&args.topic), Duration::from_secs(20))?;
    let mut partitions = TopicPartitionList::new();
    for partition in metadata.topics().iter().flat_map(|t| t.partitions()) {
        partitions.add_partition_offset(&args.topic, partition.id(), Offset::Beginning)?;
    }
    if partitions.count() == 0 {
        bail!(
            "topic {} doesn't exist or this identity can't see it",
            args.topic
        );
    }
    consumer.assign(&partitions)?;
    let mut missing: BTreeSet<String> = args.ids.into_iter().collect();
    let deadline = Instant::now() + Duration::from_secs(args.wait);
    while !missing.is_empty() && Instant::now() < deadline {
        let Some(message) = consumer.poll(Duration::from_millis(500)) else {
            continue;
        };
        let message = message?;
        let key = String::from_utf8_lossy(message.key().unwrap_or_default());
        if missing.remove(key.as_ref()) {
            let value: Value = serde_json::from_slice(message.payload().unwrap_or_default())?;
            println!("{value}");
        }
    }
    if !missing.is_empty() {
        bail!("no dead letter for {missing:?} within {}s", args.wait);
    }
    Ok(())
}

async fn probe(args: Probe) -> Result<()> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()?;
    let token = if args.anonymous {
        None
    } else {
        let token = token_source(&args.identity)?.get().await;
        Some(token.map_err(anyhow::Error::msg)?)
    };
    let body =
        json!({"jsonrpc": "2.0", "id": 1, "method": "GetTask", "params": {"id": "no-such-task"}});
    for _ in 0..args.times {
        let mut request = http
            .post(&args.url)
            .header("A2A-Version", "1.0")
            .json(&body);
        if let Some(token) = &token {
            request = request.bearer_auth(token);
        }
        // Unreachable is an answer too: verify.sh expects it from pods it calls directly.
        let (status, text) = match request.send().await {
            Ok(response) => {
                let status = response.status().as_u16();
                (status, response.text().await.unwrap_or_default())
            }
            Err(e) => (0, chain(&e)),
        };
        println!("{}", json!({"status": status, "body": short(&text)}));
    }
    Ok(())
}
