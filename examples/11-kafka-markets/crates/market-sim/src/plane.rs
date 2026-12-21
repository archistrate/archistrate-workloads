//! The control plane as `market-sim` sees it: it tails the compacted control
//! topic (spec and runs) and, at start, reads its own records back from the
//! compacted state topic (`read_committed`, so an aborted transactional
//! checkpoint is never used). Both by `assign`, without a consumer group.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use ex11_common::control::{
    ControlKind, ControlRecord, DayState, MarketSimSpec, RunSpec, RunState, StateBody, StateRecord,
    Status, header_generation, keys,
};
use ex11_common::kafka::KafkaEnv;
use ex11_common::{schemas, topics};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::util::Timeout;
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::watch;
use tracing::{info, warn};

pub const COMPONENT: &str = "market-sim";

/// The latest control records for `market-sim`.
#[derive(Debug, Clone, Default)]
pub struct ControlView {
    /// (generation, spec) of key `market-sim`; a tombstone is an empty spec (the Git defaults).
    pub spec: Option<(u64, MarketSimSpec)>,
    /// The last record that failed validation (it is ignored).
    pub error: Option<String>,
    /// run-id → (generation, spec).
    pub runs: BTreeMap<String, (u64, RunSpec)>,
}

fn assign_from_start(
    c: &impl Consumer<rdkafka::consumer::DefaultConsumerContext>,
    topic: &str,
) -> Result<()> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
    c.assign(&tpl)
        .with_context(|| format!("assigning {topic}"))?;
    Ok(())
}

fn high_watermark(env: &KafkaEnv, topic: &str) -> Result<i64> {
    let c: BaseConsumer = env.consumer(None, true)?.create()?;
    let (_, high) = c
        .fetch_watermarks(topic, 0, Timeout::After(Duration::from_secs(30)))
        .with_context(|| format!("watermarks of {topic}"))?;
    Ok(high)
}

fn apply(
    view: &mut ControlView,
    key: &str,
    payload: Option<&[u8]>,
    tombstone_generation: Option<u64>,
    validator: &schemas::Validator,
) {
    let run_id = keys::run_id(COMPONENT, key).map(str::to_owned);
    if key != COMPONENT && run_id.is_none() {
        return;
    }
    let Some(bytes) = payload else {
        match run_id {
            Some(id) => {
                view.runs.remove(&id);
            }
            // A reset (K.3b): every field back to the Git default, at the header's generation.
            None => {
                view.spec = Some((tombstone_generation.unwrap_or(0), MarketSimSpec::default()));
                view.error = None;
            }
        }
        return;
    };
    let parsed = serde_json::from_slice::<serde_json::Value>(bytes)
        .map_err(|e| e.to_string())
        .and_then(|v| schemas::check(validator, &v).map(|()| v))
        .and_then(|v| serde_json::from_value::<ControlRecord>(v).map_err(|e| e.to_string()));
    let rec = match parsed {
        Ok(r) => r,
        Err(e) => {
            warn!(key, error = %e, "ignoring an invalid control record");
            view.error = Some(format!("{key}: {e}"));
            return;
        }
    };
    match (rec.kind, run_id) {
        (ControlKind::Spec, None) => match serde_json::from_value::<MarketSimSpec>(rec.spec) {
            Ok(s) => {
                view.spec = Some((rec.generation, s));
                view.error = None;
            }
            Err(e) => view.error = Some(format!("{key}: {e}")),
        },
        (ControlKind::Run, Some(id)) => match serde_json::from_value::<RunSpec>(rec.spec) {
            Ok(s) => {
                view.runs.insert(id, (rec.generation, s));
            }
            Err(e) => view.error = Some(format!("{key}: {e}")),
        },
        _ => view.error = Some(format!("{key}: kind does not match the key")),
    }
}

/// Read the control topic to its end, then keep tailing it in the background.
pub async fn control_reader(env: &KafkaEnv) -> Result<watch::Receiver<Arc<ControlView>>> {
    let high = tokio::task::block_in_place(|| high_watermark(env, topics::CONTROL))?;
    let consumer: StreamConsumer = env
        .consumer(None, true)?
        .create()
        .context("control consumer")?;
    assign_from_start(&consumer, topics::CONTROL)?;
    let validator = schemas::validator("control.v1")?;
    let mut view = ControlView::default();
    if high > 0 {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let m = tokio::time::timeout_at(deadline, consumer.recv())
                .await
                .context("timed out reading the control topic")?;
            // Transient consumer errors (e.g. a coordinator lookup) don't stop the read.
            let m = match m {
                Ok(m) => m,
                Err(e) => {
                    warn!(error = %e, "control topic read error");
                    continue;
                }
            };
            apply(
                &mut view,
                &String::from_utf8_lossy(m.key().unwrap_or_default()),
                m.payload(),
                header_generation(m.headers()),
                &validator,
            );
            if m.offset() + 1 >= high {
                break;
            }
        }
    }
    info!(records = high, spec = ?view.spec, runs = view.runs.len(), "control topic loaded");
    let (tx, rx) = watch::channel(Arc::new(view.clone()));
    tokio::spawn(async move {
        loop {
            match consumer.recv().await {
                Ok(m) => {
                    apply(
                        &mut view,
                        &String::from_utf8_lossy(m.key().unwrap_or_default()),
                        m.payload(),
                        header_generation(m.headers()),
                        &validator,
                    );
                    if tx.send(Arc::new(view.clone())).is_err() {
                        return;
                    }
                }
                Err(e) => {
                    warn!(error = %e, "control topic read error");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });
    Ok(rx)
}

/// What a previous incarnation of this instance left in the state topic.
#[derive(Debug, Default)]
pub struct Restored {
    pub status: Option<Status>,
    pub day: Option<DayState>,
    pub runs: BTreeMap<String, RunState>,
}

pub async fn load_state(env: &KafkaEnv, instance: &str) -> Result<Restored> {
    let high = tokio::task::block_in_place(|| high_watermark(env, topics::STATE))?;
    let mut out = Restored::default();
    if high == 0 {
        return Ok(out);
    }
    let consumer: StreamConsumer = env
        .consumer(None, true)?
        .create()
        .context("state consumer")?;
    assign_from_start(&consumer, topics::STATE)?;
    let (status_key, day_key) = (
        keys::status(COMPONENT, instance),
        keys::day(COMPONENT, instance),
    );
    // read_committed stops at the last stable offset; transaction markers take offsets too,
    // so stop at the high watermark or after a quiet period.
    loop {
        let m = match tokio::time::timeout(Duration::from_secs(5), consumer.recv()).await {
            Err(_) => break,
            Ok(Err(e)) => {
                warn!(error = %e, "state topic read error");
                continue;
            }
            Ok(Ok(m)) => m,
        };
        let key = String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned();
        let rec = m
            .payload()
            .and_then(|p| serde_json::from_slice::<StateRecord>(p).ok());
        if key == status_key {
            out.status = rec.and_then(|r| {
                if let StateBody::Status(s) = r.body {
                    Some(s)
                } else {
                    None
                }
            });
        } else if key == day_key {
            out.day = rec.and_then(|r| {
                if let StateBody::Day(d) = r.body {
                    Some(d)
                } else {
                    None
                }
            });
        } else if let Some(id) = keys::run_id(COMPONENT, &key) {
            match rec.map(|r| r.body) {
                Some(StateBody::Run(r)) => {
                    out.runs.insert(id.to_owned(), r);
                }
                _ => {
                    out.runs.remove(id);
                }
            }
        }
        if m.offset() + 1 >= high {
            break;
        }
    }
    info!(status = out.status.is_some(), day = ?out.day.as_ref().map(|d| &d.sim_date), runs = out.runs.len(), "state topic loaded");
    Ok(out)
}
