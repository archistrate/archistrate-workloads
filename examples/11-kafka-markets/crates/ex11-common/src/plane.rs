//! The control plane for consumers (DESIGN §6), shared by lake-sink and
//! market-auditor (K.4a) and the lab consumers (K.4b): watch a component's spec
//! (and an instance's overrides) on the compacted `ex11.lab.control.v1`, and
//! report status to `ex11.lab.state.v1` and the timeline `ex11.lab.events.v1`.
//!
//! The spec is read from the beginning by `assign` (no group) up to the end the
//! topic had at start, then tailed. A tombstone is the Git defaults at the
//! generation of its `ex11_generation` header (K.3b). market-sim keeps its own
//! reader, which also handles bounded runs.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use rdkafka::{Offset, TopicPartitionList};
use serde::de::DeserializeOwned;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::control::{
    ControlKind, ControlRecord, StateBody, StateRecord, Status, header_generation, keys,
};
use crate::events::LabEvent;
use crate::kafka::{Acks, KafkaEnv, ProducerSettings};
use crate::{schemas, topics};

/// The latest spec record of one component.
#[derive(Debug, Clone, PartialEq)]
pub struct SpecView<S> {
    /// 0 until a record exists.
    pub generation: u64,
    /// The spec; `S::default()` (every field the Git default) for none or a tombstone.
    pub spec: S,
    /// The last record that failed validation (it is ignored).
    pub error: Option<String>,
}

impl<S: Default> Default for SpecView<S> {
    fn default() -> Self {
        Self {
            generation: 0,
            spec: S::default(),
            error: None,
        }
    }
}

fn apply<S: DeserializeOwned + Default>(
    view: &mut SpecView<S>,
    component: &str,
    payload: Option<&[u8]>,
    tombstone_generation: Option<u64>,
    validator: &schemas::Validator,
) {
    let Some(bytes) = payload else {
        *view = SpecView {
            generation: tombstone_generation.unwrap_or(0),
            spec: S::default(),
            error: None,
        };
        return;
    };
    let parsed = serde_json::from_slice::<serde_json::Value>(bytes)
        .map_err(|e| e.to_string())
        .and_then(|v| schemas::check(validator, &v).map(|()| v))
        .and_then(|v| serde_json::from_value::<ControlRecord>(v).map_err(|e| e.to_string()))
        .and_then(|r| {
            if r.kind != ControlKind::Spec || r.component != component {
                return Err(format!("not a {component} spec record"));
            }
            let spec = serde_json::from_value::<S>(r.spec).map_err(|e| e.to_string())?;
            Ok((r.generation, spec))
        });
    match parsed {
        Ok((generation, spec)) => {
            *view = SpecView {
                generation,
                spec,
                error: None,
            }
        }
        Err(e) => {
            warn!(component, error = %e, "ignoring an invalid control record");
            view.error = Some(e);
        }
    }
}

fn high_watermark(env: &KafkaEnv, topic: &str) -> Result<i64> {
    let c: BaseConsumer = env.consumer(None, true)?.create()?;
    let (_, high) = c
        .fetch_watermarks(topic, 0, Timeout::After(Duration::from_secs(30)))
        .with_context(|| format!("watermarks of {topic}"))?;
    Ok(high)
}

/// Read `component`'s spec to the end of the control topic, then keep tailing it.
pub async fn watch_spec<S>(
    env: &KafkaEnv,
    component: &'static str,
) -> Result<watch::Receiver<Arc<SpecView<S>>>>
where
    S: DeserializeOwned + Default + Clone + Send + Sync + std::fmt::Debug + 'static,
{
    let mut keys_rx = watch_keys::<S>(env, component, vec![keys::spec(component)]).await?;
    let first = keys_rx.borrow_and_update()[0].clone();
    let (tx, rx) = watch::channel(Arc::new(first));
    tokio::spawn(async move {
        while keys_rx.changed().await.is_ok() {
            let v = keys_rx.borrow_and_update()[0].clone();
            if tx.send(Arc::new(v)).is_err() {
                return;
            }
        }
    });
    Ok(rx)
}

/// Read several keys of `component` (e.g. the shared `lab-consumer` and one
/// instance's `lab-consumer/3`) to the end of the control topic, then keep
/// tailing them. The views are in the order of `keys`.
pub async fn watch_keys<S>(
    env: &KafkaEnv,
    component: &'static str,
    keys: Vec<String>,
) -> Result<watch::Receiver<Arc<Vec<SpecView<S>>>>>
where
    S: DeserializeOwned + Default + Clone + Send + Sync + std::fmt::Debug + 'static,
{
    let high = tokio::task::block_in_place(|| high_watermark(env, topics::CONTROL))?;
    let consumer: StreamConsumer = env
        .consumer(None, true)?
        .set("queued.max.messages.kbytes", "1024")
        .create()
        .context("control consumer")?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::CONTROL, 0, Offset::Beginning)?;
    consumer
        .assign(&tpl)
        .context("assigning the control topic")?;
    let validator = schemas::validator("control.v1")?;
    let mut views = vec![SpecView::<S>::default(); keys.len()];
    if high > 0 {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let m = match tokio::time::timeout_at(deadline, consumer.recv())
                .await
                .context("timed out reading the control topic")?
            {
                Ok(m) => m,
                Err(e) => {
                    warn!(error = %e, "control topic read error");
                    continue;
                }
            };
            apply_key(&mut views, &keys, component, &m, &validator);
            if m.offset() + 1 >= high {
                break;
            }
        }
    }
    info!(records = high, ?keys, generations = ?views.iter().map(|v| v.generation).collect::<Vec<_>>(), "control topic loaded");
    let (tx, rx) = watch::channel(Arc::new(views.clone()));
    tokio::spawn(async move {
        loop {
            match consumer.recv().await {
                Ok(m) => {
                    if apply_key(&mut views, &keys, component, &m, &validator)
                        && tx.send(Arc::new(views.clone())).is_err()
                    {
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

/// Apply a control record to the view of its key, if it is one of `keys`.
fn apply_key<S: DeserializeOwned + Default>(
    views: &mut [SpecView<S>],
    keys: &[String],
    component: &str,
    m: &rdkafka::message::BorrowedMessage<'_>,
    validator: &schemas::Validator,
) -> bool {
    let Some(i) = keys.iter().position(|k| m.key() == Some(k.as_bytes())) else {
        return false;
    };
    let g = header_generation(m.headers());
    apply(&mut views[i], component, m.payload(), g, validator);
    true
}

/// The last record of `key` on the compacted state topic (`None`: none, or a
/// tombstone). An instance reads its own status at start to find one-shot
/// actions it already did (DESIGN §6). Needs Read on `ex11.lab.state.v1`.
pub async fn read_state(env: &KafkaEnv, key: &str) -> Result<Option<StateRecord>> {
    let high = tokio::task::block_in_place(|| high_watermark(env, topics::STATE))?;
    if high == 0 {
        return Ok(None);
    }
    let consumer: StreamConsumer = env
        .consumer(None, true)?
        .set("queued.max.messages.kbytes", "1024")
        .create()
        .context("state reader")?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::STATE, 0, Offset::Beginning)?;
    consumer.assign(&tpl).context("assigning the state topic")?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    let mut last: Option<StateRecord> = None;
    loop {
        let m = match tokio::time::timeout_at(deadline, consumer.recv())
            .await
            .context("timed out reading the state topic")?
        {
            Ok(m) => m,
            Err(e) => {
                warn!(error = %e, "state topic read error");
                continue;
            }
        };
        if m.key() == Some(key.as_bytes()) {
            last = m
                .payload()
                .and_then(|p| serde_json::from_slice::<StateRecord>(p).ok());
        }
        if m.offset() + 1 >= high {
            return Ok(last);
        }
    }
}

/// Writes one instance's status and timeline events.
#[derive(Clone)]
pub struct Reporter {
    producer: FutureProducer,
    pub component: &'static str,
    pub instance: String,
}

impl Reporter {
    pub fn new(env: &KafkaEnv, component: &'static str, instance: &str) -> Result<Self> {
        let producer = env
            .producer(&ProducerSettings {
                acks: Acks::All,
                idempotence: true,
                linger_ms: 20,
                transactional_id: None,
            })?
            .create()
            .context("creating the status producer")?;
        Ok(Self {
            producer,
            component,
            instance: instance.to_owned(),
        })
    }

    async fn send(&self, topic: &str, key: &str, payload: &[u8]) -> Result<()> {
        let rec = FutureRecord::to(topic).key(key).payload(payload).headers(
            rdkafka::message::OwnedHeaders::new().insert(rdkafka::message::Header {
                key: "content-type",
                value: Some("application/json"),
            }),
        );
        self.producer
            .send(rec, Duration::from_secs(15))
            .await
            .map_err(|(e, _)| anyhow::anyhow!("writing to {topic}: {e}"))?;
        Ok(())
    }

    /// Write `status` as this instance's state record.
    pub async fn status(&self, status: Status) -> Result<()> {
        let rec = StateRecord {
            component: self.component.into(),
            instance: self.instance.clone(),
            updated_at: crate::now(),
            body: StateBody::Status(status),
        };
        let key = keys::status(self.component, &self.instance);
        self.send(topics::STATE, &key, &serde_json::to_vec(&rec)?)
            .await
    }

    /// Log and write a timeline event; a failed write is only logged.
    pub async fn event(&self, kind: &str, details: serde_json::Value) {
        self.event_at(kind, crate::now(), details).await;
    }

    /// [`Reporter::event`] at a given time (evidence written after the fact, e.g. after a crash).
    pub async fn event_at(&self, kind: &str, at: String, details: serde_json::Value) {
        info!(kind, %details, "timeline");
        let e = LabEvent {
            component: self.component.into(),
            instance: self.instance.clone(),
            at,
            kind: kind.into(),
            sim_time: None,
            details,
        };
        let key = format!("{}/{}", self.component, self.instance);
        let payload = serde_json::to_vec(&e).expect("serialisable");
        if let Err(err) = self.send(topics::EVENTS, &key, &payload).await {
            warn!(error = %err, kind, "timeline write failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::LakeSinkSpec;

    fn rec(generation: u64, spec: serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(
            &serde_json::json!({"component": "lake-sink", "kind": "spec",
            "generation": generation, "updated_at": "2026-12-21T17:00:00.000000Z",
            "updated_by": "t", "spec": spec}),
        )
        .unwrap()
    }

    #[test]
    fn specs_tombstones_and_invalid_records() {
        let v = schemas::validator("control.v1").unwrap();
        let mut view = SpecView::<LakeSinkSpec>::default();
        apply(
            &mut view,
            "lake-sink",
            Some(&rec(
                3,
                serde_json::json!({"running": false, "rotate_s": 20}),
            )),
            None,
            &v,
        );
        assert_eq!(view.generation, 3);
        assert_eq!(view.spec.running, Some(false));
        assert_eq!(view.spec.rotate_s, Some(20));
        // Outside control.v1.json: ignored, the last good spec stays.
        apply(
            &mut view,
            "lake-sink",
            Some(&rec(4, serde_json::json!({"rotate_s": 1}))),
            None,
            &v,
        );
        assert_eq!(view.generation, 3);
        assert!(view.error.as_deref().unwrap().contains("rotate_s"));
        // A reset: the Git defaults at the header's generation.
        apply(&mut view, "lake-sink", None, Some(5), &v);
        assert_eq!(
            view,
            SpecView {
                generation: 5,
                spec: LakeSinkSpec::default(),
                error: None
            }
        );
    }
}
