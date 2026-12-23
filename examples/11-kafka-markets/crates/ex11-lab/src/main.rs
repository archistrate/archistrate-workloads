//! `ex11-lab`: the lab's Kafka CLI, run as Jobs by `deploy.sh`, `verify.sh`,
//! `teardown.sh` and the experiments (DESIGN §10), as whichever identity the
//! Job is given (`EX11_OIDC_CLIENT_ID`/`_SECRET`).
//!
//! Every check prints what it saw and exits 0 (as expected) or 1 (not); 2 is an error.

mod instruments;
mod probe;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use ex11_common::control::{
    ControlKind, ControlRecord, GENERATION_HEADER, header_generation, keys,
};
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::murmur2::partition_for_key;
use ex11_common::{schemas, topics};
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::{Client, DefaultClientContext};
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use rdkafka::{ClientContext, Offset, TopicPartitionList};

const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Parser)]
#[command(
    version,
    about = "11-kafka-markets lab CLI: probes, verification, control records, test groups, cleanup"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Expect {
    /// The call succeeds.
    Ok,
    /// TOPIC_AUTHORIZATION_FAILED (an ACL refuses it).
    Denied,
    /// The broker refuses the SASL authentication.
    AuthFailed,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Check that the embedded schema fixtures pass and fail as labelled.
    Schemas,
    /// Produce one probe record to TOPIC and compare the outcome with --expect.
    Produce {
        #[arg(long)]
        topic: String,
        #[arg(long, value_enum)]
        expect: Expect,
    },
    /// Request cluster metadata (connect and authenticate); compare with --expect.
    Connect {
        #[arg(long, value_enum)]
        expect: Expect,
    },
    /// Wait until the end offset of every partition of every TOPIC advances.
    Offsets {
        #[arg(long = "topic", required = true)]
        topics: Vec<String>,
        /// Give up after this many seconds.
        #[arg(long, default_value_t = 420)]
        within: u64,
    },
    /// Read the last records of every partition: each key must sit on one
    /// partition, the one Java's default partitioner picks (murmur2 mod n).
    Partitioning {
        #[arg(long = "topic", required = true)]
        topics: Vec<String>,
        /// Records per partition.
        #[arg(long, default_value_t = 500)]
        sample: i64,
    },
    /// Validate the last records of every partition of TOPIC against SCHEMA.
    Validate {
        #[arg(long)]
        topic: String,
        #[arg(long)]
        schema: String,
        #[arg(long, default_value_t = 200)]
        sample: i64,
    },
    /// Write a control record (generation = the current one + 1).
    Control {
        #[arg(long, default_value = "market-sim")]
        component: String,
        /// Key; defaults to the component (its spec). `<component>/run/<id>` for a run.
        #[arg(long)]
        key: Option<String>,
        /// The spec as JSON (validated against control.v1 before writing).
        #[arg(long, default_value = "{}")]
        spec: String,
        #[arg(long, default_value = "ex11-lab")]
        by: String,
        /// Write a tombstone instead (cancels a run; for a spec, back to the Git defaults).
        #[arg(long)]
        delete: bool,
    },
    /// Join GROUP and read TOPIC slowly for SECONDS, committing every second: a
    /// running group with lag on every partition (the console's group checks).
    /// Partitions without a committed offset start at the log start, committed
    /// at once, so each assigned partition shows a lag from the first second.
    Consume {
        #[arg(long)]
        group: String,
        #[arg(long)]
        topic: String,
        /// `classic` (JoinGroup/SyncGroup) or `consumer` (KIP-848).
        #[arg(long, default_value = "classic")]
        protocol: String,
        #[arg(long, default_value_t = 120)]
        seconds: u64,
        /// Records per second at most.
        #[arg(long, default_value_t = 20)]
        rate: u32,
    },
    /// Print topics and consumer groups with PREFIX ("topic <name>" / "group <name>").
    List {
        #[arg(long, default_value = "ex11.")]
        prefix: String,
    },
    /// Analyse the lab consumers' timeline of GROUP on TOPIC (DESIGN §7.5): per
    /// partition the duplicates, gaps and moves, as JSON. Fails when it finds a gap.
    Evidence {
        #[arg(long)]
        group: String,
        #[arg(long)]
        topic: String,
        /// Only events at or after this time (RFC 3339); default: the whole timeline.
        #[arg(long)]
        since: Option<String>,
    },
    /// Read TOPIC to its end: duplicates, missing seqs, per-key order and placement, a content hash.
    Audit {
        #[arg(long)]
        topic: String,
        /// Also count the records of open and aborted transactions.
        #[arg(long)]
        read_uncommitted: bool,
    },
    /// Copy SOURCE into the scratch topic TARGET in transactions, aborting every Nth, then hold
    /// one open: what each isolation level sees (experiment D3).
    TxCopy {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        /// Records per transaction.
        #[arg(long, default_value_t = 500)]
        batch: usize,
        #[arg(long, default_value_t = 4)]
        abort_every: usize,
        /// Seconds the last transaction stays open (under transaction.timeout.ms, 60 s).
        #[arg(long, default_value_t = 10)]
        hold_s: u64,
    },
    /// Create the compacted scratch topic TOPIC, fill it and watch the cleaner (experiment S4).
    Compaction {
        #[arg(long)]
        topic: String,
        #[arg(long, default_value_t = 5000)]
        segment_ms: u64,
        /// Give up after this many seconds.
        #[arg(long, default_value_t = 300)]
        within: u64,
    },
    /// Commit GROUP's offsets on TOPIC at the first record at or after TIMESTAMP (experiment R1).
    ResetGroup {
        #[arg(long)]
        group: String,
        #[arg(long)]
        topic: String,
        /// RFC 3339.
        #[arg(long)]
        timestamp: String,
    },
    /// Write to the scratch topic TOPIC once a second with one producer for SECONDS, past its
    /// token's lifetime (experiment A2).
    Reauth {
        #[arg(long)]
        topic: String,
        #[arg(long)]
        seconds: u64,
    },
    /// Write to every partition of the scratch topic TOPIC for SECONDS, without retries: when
    /// writes failed, and with what (experiments D2, O1, O4).
    Probe {
        #[arg(long)]
        topic: String,
        /// `all`, `1`, `0`; repeat it to compare them side by side.
        #[arg(long = "acks", value_parser = parse_acks, default_value = "all")]
        acks: Vec<Acks>,
        #[arg(long)]
        seconds: u64,
        #[arg(long, default_value_t = 200)]
        every_ms: u64,
        /// How long a write may take before it counts as failed.
        #[arg(long, default_value_t = 2000)]
        timeout_ms: u64,
    },
    /// Delete the consumer groups and topics with these prefixes.
    Cleanup {
        #[arg(long, default_value = "ex11.")]
        groups: String,
        #[arg(long, default_value = "ex11.scratch.")]
        topics: String,
    },
}

/// Remembers the client-level errors librdkafka reports (authentication, transport).
#[derive(Clone, Default)]
struct Ctx {
    errors: Arc<Mutex<Vec<(RDKafkaErrorCode, String)>>>,
}

impl ClientContext for Ctx {
    fn error(&self, error: KafkaError, reason: &str) {
        let code = error.rdkafka_error_code().unwrap_or(RDKafkaErrorCode::Fail);
        self.errors.lock().unwrap().push((code, reason.to_owned()));
    }
    // librdkafka calls the log callback from its own threads, so an authentication
    // failure is seen even when the client is never polled.
    fn log(&self, _level: RDKafkaLogLevel, _fac: &str, log_message: &str) {
        if log_message.contains("SASL authentication error")
            || log_message.contains("Authentication failed")
        {
            self.errors
                .lock()
                .unwrap()
                .push((RDKafkaErrorCode::Authentication, log_message.to_owned()));
        }
    }
}
impl ConsumerContext for Ctx {}

impl Ctx {
    fn auth_failed(&self) -> Option<String> {
        self.errors
            .lock()
            .unwrap()
            .iter()
            .find(|(c, r)| {
                *c == RDKafkaErrorCode::Authentication || r.contains("SASL authentication error")
            })
            .map(|(_, r)| r.clone())
    }
}

fn main() {
    ex11_common::init_logging();
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    match rt.block_on(run(cli.cmd)) {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("error: {e:#}");
            std::process::exit(2);
        }
    }
}

fn parse_acks(s: &str) -> Result<Acks, String> {
    match s {
        "0" => Ok(Acks::Zero),
        "1" => Ok(Acks::One),
        "all" => Ok(Acks::All),
        _ => Err("0, 1 or all".to_owned()),
    }
}

async fn run(cmd: Cmd) -> Result<bool> {
    if let Cmd::Schemas = cmd {
        return Ok(check_schemas());
    }
    let env = KafkaEnv::from_env("lab")?;
    println!("as principal {}", env.principal());
    match cmd {
        Cmd::Schemas => unreachable!(),
        Cmd::Produce { topic, expect } => produce(&env, &topic, expect).await,
        Cmd::Connect { expect } => connect(&env, expect),
        Cmd::Offsets { topics, within } => offsets(&env, &topics, within),
        Cmd::Partitioning { topics, sample } => partitioning(&env, &topics, sample),
        Cmd::Validate {
            topic,
            schema,
            sample,
        } => validate(&env, &topic, &schema, sample),
        Cmd::Control {
            component,
            key,
            spec,
            by,
            delete,
        } => control(&env, &component, key, &spec, &by, delete).await,
        Cmd::Consume {
            group,
            topic,
            protocol,
            seconds,
            rate,
        } => consume(&env, &group, &topic, &protocol, seconds, rate),
        Cmd::List { prefix } => list(&env, &prefix, true).map(|_| true),
        Cmd::Cleanup { groups, topics } => cleanup(&env, &groups, &topics).await,
        Cmd::Audit {
            topic,
            read_uncommitted,
        } => instruments::audit(&env, &topic, !read_uncommitted),
        Cmd::TxCopy {
            source,
            target,
            batch,
            abort_every,
            hold_s,
        } => {
            let o = instruments::TxCopy {
                source,
                target,
                batch,
                abort_every,
                hold_s,
            };
            instruments::tx_copy(&env, &o).await
        }
        Cmd::Compaction {
            topic,
            segment_ms,
            within,
        } => instruments::compaction(&env, &topic, segment_ms, within).await,
        Cmd::ResetGroup {
            group,
            topic,
            timestamp,
        } => instruments::reset_group(&env, &group, &topic, &timestamp),
        Cmd::Probe {
            topic,
            acks,
            seconds,
            every_ms,
            timeout_ms,
        } => {
            let p = probe::Probe {
                topic,
                acks,
                seconds,
                every_ms,
                timeout_ms,
            };
            probe::probe(&env, &p).await
        }
        Cmd::Reauth { topic, seconds } => instruments::reauth(&env, &topic, seconds).await,
        Cmd::Evidence {
            group,
            topic,
            since,
        } => evidence(&env, &group, &topic, since.as_deref()),
    }
}

fn check_schemas() -> bool {
    let results = match schemas::selftest() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e:#}");
            return false;
        }
    };
    let mut ok = true;
    for r in &results {
        let label = if r.fixture.valid { "valid" } else { "invalid" };
        match &r.failure {
            None => println!("ok   {}.{} ({label})", r.fixture.schema, r.fixture.case),
            Some(f) => {
                ok = false;
                println!(
                    "FAIL {}.{} ({label}): {f}",
                    r.fixture.schema, r.fixture.case
                );
            }
        }
    }
    println!(
        "{} fixtures, {}",
        results.len(),
        if ok {
            "all as labelled"
        } else {
            "some NOT as labelled"
        }
    );
    ok
}

fn consumer(env: &KafkaEnv) -> Result<(BaseConsumer<Ctx>, Ctx)> {
    let ctx = Ctx::default();
    let c = env
        .consumer(None, true)?
        .create_with_context(ctx.clone())
        .context("creating a consumer")?;
    Ok((c, ctx))
}

fn partition_count(client: &Client<Ctx>, topic: &str) -> Result<i32> {
    let md = client
        .fetch_metadata(Some(topic), TIMEOUT)
        .with_context(|| format!("metadata of {topic}"))?;
    let t = md.topics().first().context("no topic metadata")?;
    if let Some(e) = t.error() {
        bail!("{topic}: {:?}", RDKafkaErrorCode::from(e));
    }
    Ok(i32::try_from(t.partitions().len())?)
}

async fn produce(env: &KafkaEnv, topic: &str, expect: Expect) -> Result<bool> {
    let settings = ProducerSettings {
        acks: Acks::All,
        idempotence: false,
        linger_ms: 0,
        transactional_id: None,
    };
    let ctx = Ctx::default();
    let mut cfg = env.producer(&settings)?;
    cfg.set("message.timeout.ms", "30000").set("retries", "0");
    let p: FutureProducer<Ctx> = cfg.create_with_context(ctx.clone())?;
    let payload = format!(
        "{{\"probe\":\"ex11-lab\",\"at\":\"{}\"}}",
        ex11_common::now()
    );
    let res = p
        .send(
            FutureRecord::to(topic)
                .key("ex11-lab-probe")
                .payload(&payload),
            Timeout::After(TIMEOUT),
        )
        .await;
    let got = match &res {
        Ok(_) => Expect::Ok,
        Err((e, _))
            if e.rdkafka_error_code() == Some(RDKafkaErrorCode::TopicAuthorizationFailed) =>
        {
            Expect::Denied
        }
        Err(_) if ctx.auth_failed().is_some() => Expect::AuthFailed,
        Err((e, _)) => {
            println!("produce to {topic}: unexpected error {e}");
            return Ok(false);
        }
    };
    let outcome = match &res {
        Ok(d) => format!("written to partition {} offset {}", d.partition, d.offset),
        Err((e, _)) => format!("refused: {e}"),
    };
    println!("produce to {topic}: {outcome} (expected {expect:?}, got {got:?})");
    Ok(got == expect)
}

fn connect(env: &KafkaEnv, expect: Expect) -> Result<bool> {
    let (c, ctx) = consumer(env)?;
    let res = c.fetch_metadata(None, Timeout::After(Duration::from_secs(20)));
    if res.is_err() {
        // Serve queued error events (the error callback runs on poll).
        for _ in 0..10 {
            let _ = c.poll(Duration::from_millis(100));
        }
    }
    let got = match res {
        Ok(md) => {
            println!(
                "connected: {} brokers, {} topics visible",
                md.brokers().len(),
                md.topics().len()
            );
            Expect::Ok
        }
        Err(e) => match ctx.auth_failed() {
            Some(reason) => {
                println!("authentication refused: {reason}");
                Expect::AuthFailed
            }
            None => {
                println!("metadata failed without an authentication error: {e}");
                return Ok(false);
            }
        },
    };
    println!("expected {expect:?}, got {got:?}");
    Ok(got == expect)
}

fn watermarks(c: &BaseConsumer<Ctx>, topic: &str, n: i32) -> Result<Vec<(i64, i64)>> {
    (0..n)
        .map(|p| {
            c.fetch_watermarks(topic, p, TIMEOUT)
                .with_context(|| format!("{topic}/{p} watermarks"))
        })
        .collect()
}

fn offsets(env: &KafkaEnv, topics: &[String], within: u64) -> Result<bool> {
    let (c, _) = consumer(env)?;
    let mut start = BTreeMap::new();
    for t in topics {
        let n = partition_count(c.client(), t)?;
        start.insert(t.clone(), watermarks(&c, t, n)?);
    }
    let deadline = Instant::now() + Duration::from_secs(within);
    loop {
        let mut pending = Vec::new();
        let mut table = Vec::new();
        for (t, before) in &start {
            let now = watermarks(&c, t, i32::try_from(before.len())?)?;
            for (p, ((_, h0), (_, h1))) in before.iter().zip(&now).enumerate() {
                table.push(format!("{t}/{p}: {h0} -> {h1} (+{})", h1 - h0));
                if h1 <= h0 {
                    pending.push(format!("{t}/{p}"));
                }
            }
        }
        if pending.is_empty() {
            table.iter().for_each(|l| println!("{l}"));
            println!("every partition advanced");
            return Ok(true);
        }
        if Instant::now() >= deadline {
            table.iter().for_each(|l| println!("{l}"));
            println!("not advanced within {within}s: {}", pending.join(", "));
            return Ok(false);
        }
        std::thread::sleep(Duration::from_secs(5));
    }
}

type Tail = Vec<(i32, Option<Vec<u8>>, Option<Vec<u8>>)>;

/// The last `sample` records of every partition: (partition, key, payload).
fn tail(c: &BaseConsumer<Ctx>, topic: &str, sample: i64) -> Result<Tail> {
    let n = partition_count(c.client(), topic)?;
    let marks = watermarks(c, topic, n)?;
    let mut tpl = TopicPartitionList::new();
    let mut remaining: HashMap<i32, i64> = HashMap::new();
    for (p, (low, high)) in marks.iter().enumerate() {
        let p = i32::try_from(p)?;
        if high > low {
            tpl.add_partition_offset(topic, p, Offset::Offset((high - sample).max(*low)))?;
            remaining.insert(p, *high);
        }
    }
    let mut out = Vec::new();
    if remaining.is_empty() {
        return Ok(out);
    }
    c.assign(&tpl)?;
    let deadline = Instant::now() + TIMEOUT;
    while !remaining.is_empty() && Instant::now() < deadline {
        match c.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => {
                out.push((
                    m.partition(),
                    m.key().map(<[u8]>::to_vec),
                    m.payload().map(<[u8]>::to_vec),
                ));
                if remaining
                    .get(&m.partition())
                    .is_some_and(|h| m.offset() + 1 >= *h)
                {
                    remaining.remove(&m.partition());
                }
            }
            Some(Err(e)) => eprintln!("reading {topic}: {e} (continuing)"),
            None => {}
        }
    }
    c.unassign()?;
    Ok(out)
}

fn partitioning(env: &KafkaEnv, topics: &[String], sample: i64) -> Result<bool> {
    let (c, _) = consumer(env)?;
    let mut ok = true;
    for t in topics {
        let n = partition_count(c.client(), t)?;
        let records = tail(&c, t, sample)?;
        let mut placed: BTreeMap<Vec<u8>, BTreeSet<i32>> = BTreeMap::new();
        let (mut keyed, mut mismatches) = (0u64, Vec::new());
        let mut seen = BTreeSet::new();
        for (p, key, _) in &records {
            seen.insert(*p);
            let Some(k) = key else { continue };
            keyed += 1;
            placed.entry(k.clone()).or_default().insert(*p);
            let expected = partition_for_key(k, n);
            if expected != *p {
                mismatches.push(format!(
                    "{} on {p}, murmur2 says {expected}",
                    String::from_utf8_lossy(k)
                ));
            }
        }
        let split: Vec<_> = placed
            .iter()
            .filter(|(_, ps)| ps.len() > 1)
            .map(|(k, ps)| format!("{} on {ps:?}", String::from_utf8_lossy(k)))
            .collect();
        println!(
            "{t}: {n} partitions, {} records from {} partitions, {keyed} keyed, {} distinct keys; \
             murmur2 mismatches {}, keys on more than one partition {}",
            records.len(),
            seen.len(),
            placed.len(),
            mismatches.len(),
            split.len()
        );
        mismatches
            .iter()
            .take(5)
            .chain(split.iter().take(5))
            .for_each(|l| println!("  {l}"));
        if keyed == 0 || !mismatches.is_empty() || !split.is_empty() {
            ok = false;
        }
    }
    Ok(ok)
}

fn validate(env: &KafkaEnv, topic: &str, schema: &str, sample: i64) -> Result<bool> {
    let validator = schemas::validator(schema)?;
    let (c, _) = consumer(env)?;
    let records = tail(&c, topic, sample)?;
    let mut bad = Vec::new();
    for (p, _, payload) in &records {
        let Some(bytes) = payload else { continue };
        let res = serde_json::from_slice::<serde_json::Value>(bytes)
            .map_err(|e| e.to_string())
            .and_then(|v| schemas::check(&validator, &v));
        if let Err(e) = res {
            bad.push(format!("partition {p}: {e}"));
        }
    }
    println!(
        "{topic}: {} records checked against {schema}, {} invalid",
        records.len(),
        bad.len()
    );
    bad.iter().take(5).for_each(|l| println!("  {l}"));
    Ok(!records.is_empty() && bad.is_empty())
}

fn evidence(env: &KafkaEnv, group: &str, topic: &str, since: Option<&str>) -> Result<bool> {
    let (c, _) = consumer(env)?;
    let start = match since {
        Some(t) => {
            let ms = chrono::DateTime::parse_from_rfc3339(t)
                .context("--since is not RFC 3339")?
                .timestamp_millis();
            let mut q = TopicPartitionList::new();
            q.add_partition_offset(topics::EVENTS, 0, Offset::Offset(ms))?;
            let found = c.offsets_for_times(q, TIMEOUT)?;
            found.elements()[0].offset()
        }
        None => Offset::Beginning,
    };
    let (_, high) = c.fetch_watermarks(topics::EVENTS, 0, TIMEOUT)?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::EVENTS, 0, start)?;
    c.assign(&tpl)?;
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut done = matches!(start, Offset::End);
    while !done && Instant::now() < deadline {
        match c.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => {
                if let Some(e) = m
                    .payload()
                    .and_then(|p| serde_json::from_slice::<ex11_common::events::LabEvent>(p).ok())
                {
                    events.push(e);
                }
                done = m.offset() + 1 >= high;
            }
            Some(Err(e)) => eprintln!("reading {}: {e} (continuing)", topics::EVENTS),
            None => done = high == 0,
        }
    }
    let n = partition_count(c.client(), topic)?;
    let marks = watermarks(&c, topic, n)?
        .into_iter()
        .enumerate()
        .map(|(p, m)| (p as i32, m))
        .collect();
    let e = ex11_common::evidence::analyse(&events, group, topic, &marks);
    println!("{}", serde_json::to_string_pretty(&e)?);
    Ok(e.gaps == 0)
}

/// The current generation of the control keys `same` accepts (reads the compacted topic to its end).
fn current_generation(env: &KafkaEnv, same: impl Fn(&str) -> bool) -> Result<Option<u64>> {
    let (c, _) = consumer(env)?;
    let (low, high) = c.fetch_watermarks(topics::CONTROL, 0, TIMEOUT)?;
    if high <= low {
        return Ok(None);
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::CONTROL, 0, Offset::Beginning)?;
    c.assign(&tpl)?;
    let mut generation = None;
    let deadline = Instant::now() + TIMEOUT;
    while Instant::now() < deadline {
        if let Some(m) = c.poll(Duration::from_millis(500)) {
            let m = match m {
                Ok(m) => m,
                Err(e) => {
                    eprintln!("reading {}: {e} (continuing)", topics::CONTROL);
                    continue;
                }
            };
            if m.key()
                .and_then(|k| std::str::from_utf8(k).ok())
                .is_some_and(&same)
            {
                let g = match m.payload() {
                    Some(p) => serde_json::from_slice::<ControlRecord>(p)
                        .ok()
                        .map(|r| r.generation),
                    None => header_generation(m.headers()),
                };
                generation = generation.max(g);
            }
            if m.offset() + 1 >= high {
                return Ok(generation);
            }
        }
    }
    bail!("timed out reading {}", topics::CONTROL)
}

async fn control(
    env: &KafkaEnv,
    component: &str,
    key: Option<String>,
    spec: &str,
    by: &str,
    delete: bool,
) -> Result<bool> {
    let key = key.unwrap_or_else(|| component.to_owned());
    let kind = if key.contains("/run/") {
        ControlKind::Run
    } else {
        ControlKind::Spec
    };
    // A run counts on its own key; a spec on every spec key of the component (its
    // own and the instances' `<component>/<n>`), whose maximum is the instances' generation.
    let generation = if kind == ControlKind::Run {
        current_generation(env, |k| k == key)?
    } else {
        current_generation(env, |k| {
            k == component || keys::instance_ordinal(component, k).is_some()
        })?
    }
    .map_or(0, |g| g + 1);
    let payload = if delete {
        None
    } else {
        let record = ControlRecord {
            component: component.to_owned(),
            kind,
            generation,
            updated_at: ex11_common::now(),
            updated_by: by.to_owned(),
            spec: serde_json::from_str(spec).context("--spec is not JSON")?,
        };
        let value = serde_json::to_value(&record)?;
        if let Err(e) = schemas::check(&schemas::validator("control.v1")?, &value) {
            println!("refusing to write an invalid control record: {e}");
            return Ok(false);
        }
        Some(serde_json::to_vec(&value)?)
    };
    let settings = ProducerSettings {
        acks: Acks::All,
        idempotence: true,
        linger_ms: 0,
        transactional_id: None,
    };
    let p: FutureProducer = env.producer(&settings)?.create()?;
    let mut rec = FutureRecord::to(topics::CONTROL).key(&key);
    match &payload {
        Some(v) => rec = rec.payload(v),
        None => {
            rec = rec.headers(OwnedHeaders::new().insert(Header {
                key: GENERATION_HEADER,
                value: Some(generation.to_string().as_bytes()),
            }))
        }
    }
    match p.send(rec, Timeout::After(TIMEOUT)).await {
        Ok(d) => {
            let what = if delete {
                format!("tombstone (generation {generation})")
            } else {
                format!("generation {generation}: {spec}")
            };
            println!(
                "{}[{}] key {key}: {what} (offset {})",
                topics::CONTROL,
                d.partition,
                d.offset
            );
            Ok(true)
        }
        Err((e, _)) => {
            println!("writing {key} failed: {e}");
            Ok(false)
        }
    }
}

fn consume(
    env: &KafkaEnv,
    group: &str,
    topic: &str,
    protocol: &str,
    seconds: u64,
    rate: u32,
) -> Result<bool> {
    if !group.starts_with(topics::PREFIX) {
        bail!("{group}: groups must start with {}", topics::PREFIX);
    }
    if !matches!(protocol, "classic" | "consumer") {
        bail!("--protocol must be classic or consumer");
    }
    let ctx = Ctx::default();
    let mut cfg = env.consumer(Some(group), true)?;
    // Small fetches interleave the partitions in the local queue, and a small
    // queue fits the Job's memory limit: librdkafka prefetches up to 64 MiB by default.
    cfg.set("group.protocol", protocol)
        .set("max.partition.fetch.bytes", "65536")
        .set("fetch.max.bytes", "1048576")
        .set("queued.min.messages", "1000")
        .set("queued.max.messages.kbytes", "4096");
    let c: BaseConsumer<Ctx> = cfg.create_with_context(ctx.clone())?;
    c.subscribe(&[topic])?;
    let pause = Duration::from_secs_f64(1.0 / f64::from(rate.max(1)));
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let (mut seeded, mut consumed, mut last_commit) = (false, 0u64, Instant::now());
    while Instant::now() < deadline {
        if let Some(why) = ctx.auth_failed() {
            println!("authentication failed: {why}");
            return Ok(false);
        }
        match c.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => {
                c.store_offset_from_message(&m)?;
                consumed += 1;
                std::thread::sleep(pause);
            }
            Some(Err(e)) => eprintln!("reading {topic}: {e} (continuing)"),
            None => {}
        }
        if !seeded {
            let assigned = c.assignment()?;
            if assigned.count() > 0 {
                seeded = true;
                let mut start = TopicPartitionList::new();
                for e in c.committed(TIMEOUT)?.elements() {
                    if !matches!(e.offset(), Offset::Offset(_)) {
                        let (low, _) = c.fetch_watermarks(e.topic(), e.partition(), TIMEOUT)?;
                        start.add_partition_offset(
                            e.topic(),
                            e.partition(),
                            Offset::Offset(low),
                        )?;
                    }
                }
                if start.count() > 0 {
                    c.commit(&start, CommitMode::Sync)?;
                }
                println!(
                    "{group} ({protocol}): assigned {} partitions of {topic}; {} started at the log start",
                    assigned.count(),
                    start.count()
                );
            }
        }
        if last_commit.elapsed() >= Duration::from_secs(1) {
            last_commit = Instant::now();
            // Nothing stored since the last commit is not an error here.
            if let Err(e) = c.commit_consumer_state(CommitMode::Sync)
                && e.rdkafka_error_code() != Some(RDKafkaErrorCode::NoOffset)
            {
                eprintln!("commit: {e} (continuing)");
            }
        }
    }
    let _ = c.commit_consumer_state(CommitMode::Sync);
    println!("{group}: consumed {consumed} records of {topic} in {seconds}s, leaving the group");
    c.unsubscribe();
    Ok(seeded && consumed > 0)
}

fn list(env: &KafkaEnv, prefix: &str, print: bool) -> Result<(Vec<String>, Vec<String>)> {
    let (c, _) = consumer(env)?;
    let md = c.fetch_metadata(None, TIMEOUT)?;
    let topics: Vec<String> = md
        .topics()
        .iter()
        .map(|t| t.name().to_owned())
        .filter(|n| n.starts_with(prefix))
        .collect();
    // ListConsumerGroups, not the classic ListGroups + DescribeGroups: it also
    // sees groups on the consumer protocol (KIP-848).
    let groups: Vec<String> = ex11_common::groups::list(c.client())?
        .into_iter()
        .map(|g| g.id)
        .filter(|n| n.starts_with(prefix))
        .collect();
    if print {
        topics.iter().for_each(|t| println!("topic {t}"));
        groups.iter().for_each(|g| println!("group {g}"));
    }
    Ok((topics, groups))
}

async fn cleanup(env: &KafkaEnv, group_prefix: &str, topic_prefix: &str) -> Result<bool> {
    let (topics, _) = list(env, topic_prefix, false)?;
    let (_, groups) = list(env, group_prefix, false)?;
    let admin: AdminClient<DefaultClientContext> = env.base()?.create().context("admin client")?;
    let opts = AdminOptions::new().operation_timeout(Some(TIMEOUT));
    let mut ok = true;
    if !groups.is_empty() {
        // A static member (lake-sink's group.instance.id) doesn't leave its group when its
        // pod goes: the group stays non-empty until session.timeout.ms (45 s) expires it.
        let mut pending = groups.clone();
        let deadline = Instant::now() + Duration::from_secs(90);
        while !pending.is_empty() {
            let refs: Vec<&str> = pending.iter().map(String::as_str).collect();
            let mut retry = Vec::new();
            for r in admin.delete_groups(&refs, &opts).await? {
                match r {
                    Ok(g) => println!("deleted group {g}"),
                    Err((g, RDKafkaErrorCode::NonEmptyGroup)) if Instant::now() < deadline => {
                        println!("group {g}: not empty yet (a static member's session), retrying");
                        retry.push(g);
                    }
                    Err((g, e)) => {
                        ok = false;
                        println!("group {g}: {e:?}");
                    }
                }
            }
            pending = retry;
            if !pending.is_empty() {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
    if !topics.is_empty() {
        let refs: Vec<&str> = topics.iter().map(String::as_str).collect();
        for r in admin.delete_topics(&refs, &opts).await? {
            match r {
                Ok(t) => println!("deleted topic {t}"),
                Err((t, e)) => {
                    ok = false;
                    println!("topic {t}: {e:?}");
                }
            }
        }
    }
    println!("cleanup: {} groups, {} topics", groups.len(), topics.len());
    Ok(ok)
}
