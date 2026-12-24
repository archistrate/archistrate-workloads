//! Dead letters: every event that didn't end in a completed run, with the reason.
//!
//! The waker writes them, not a Kafka trigger of the Sensor. Argo Events' Kafka trigger
//! (v1.9.11) turns off TLS verification whenever TLS is on, and reports success before
//! the broker has the record.

use std::future::Future;
use std::time::Duration;

use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::{Value, json};

use crate::event::Record;

pub const DEAD_LETTER_TYPE: &str = "dev.archistrate.ex07.alert.dead-letter.v1";
const SOURCE: &str = "/ex-07-ambient-agent/waker";

#[derive(Debug, Clone, PartialEq)]
pub struct DeadLetter {
    /// The original event's id, or Argo's event id if it had none.
    pub key: String,
    pub argo_id: String,
    pub reason: String,
    pub detail: String,
    /// The record's value: the three above, and the original event.
    pub value: Value,
}

impl DeadLetter {
    pub fn new(record: &Record, reason: &str, detail: &str, task_id: Option<&str>) -> Self {
        let value = json!({
            "reason": reason,
            "detail": detail,
            "task_id": task_id,
            "dead_lettered_at": chrono::Utc::now().to_rfc3339(),
            "event": {
                "id": record.event_id(),
                "argo_id": record.argo_id,
                "topic": record.topic,
                "partition": record.partition,
                "key": record.key,
                "headers": record.headers,
                "value": String::from_utf8_lossy(&record.value),
            },
        });
        Self {
            key: record.event_id().unwrap_or(&record.argo_id).to_owned(),
            argo_id: record.argo_id.clone(),
            reason: reason.to_owned(),
            detail: detail.to_owned(),
            value,
        }
    }

    /// For a request that isn't an Argo event at all.
    pub fn unreadable(body: &[u8], detail: &str) -> Self {
        let record = Record {
            argo_id: "unreadable".into(),
            value: body.to_vec(),
            ..Record::default()
        };
        Self::new(&record, "invalid_event", detail, None)
    }
}

pub trait DeadLetters: Send + Sync + 'static {
    /// `Ok` once the letter is stored for good.
    fn write(&self, letter: &DeadLetter) -> impl Future<Output = Result<(), String>> + Send;
}

pub struct KafkaDeadLetters {
    pub producer: FutureProducer,
    pub topic: String,
}

impl DeadLetters for KafkaDeadLetters {
    async fn write(&self, letter: &DeadLetter) -> Result<(), String> {
        let value = letter.value.to_string();
        let record = FutureRecord::to(&self.topic)
            .key(&letter.key)
            .payload(&value)
            .headers(cloud_event(&letter.argo_id, SOURCE, DEAD_LETTER_TYPE));
        self.producer
            .send(record, Duration::from_secs(20))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.to_string())
    }
}

/// CloudEvents attributes as Kafka headers (binary mode, workloads ADR 0003 decision 8).
pub fn cloud_event(id: &str, source: &str, ty: &str) -> OwnedHeaders {
    [
        ("ce_specversion", "1.0"),
        ("ce_id", id),
        ("ce_source", source),
        ("ce_type", ty),
        ("content-type", "application/json"),
    ]
    .into_iter()
    .fold(OwnedHeaders::new(), |headers, (key, value)| {
        headers.insert(Header {
            key,
            value: Some(value),
        })
    })
}
