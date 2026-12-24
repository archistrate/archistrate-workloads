//! From what the Sensor posts to the alert the agent sees.
//!
//! The Sensor sends Argo Events' whole event: `{"context": {...}, "data": "<base64>"}`.
//! `data` is the Kafka EventSource's JSON: topic, partition, key, headers and the
//! record's value, base64 again (`jsonBody: false`, because with `true` the EventSource
//! drops a value that isn't JSON, and nobody would ever see it).

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const ALERT_TYPE: &str = "dev.archistrate.ex07.alert.v1";

/// One Kafka record, as the EventSource saw it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Record {
    /// Argo's event id: `<source>:<event>:<broker>:<topic>:<partition>:<offset>`.
    pub argo_id: String,
    pub topic: String,
    pub partition: i64,
    pub key: String,
    pub headers: BTreeMap<String, String>,
    pub value: Vec<u8>,
}

#[derive(Deserialize)]
struct Envelope {
    context: Context,
    data: String,
}

#[derive(Deserialize)]
struct Context {
    id: String,
}

#[derive(Deserialize)]
struct KafkaData {
    topic: String,
    #[serde(default)]
    partition: i64,
    #[serde(default)]
    key: String,
    #[serde(default)]
    headers: Option<BTreeMap<String, String>>,
    #[serde(default)]
    body: Option<String>,
}

impl Record {
    pub fn from_argo(body: &[u8]) -> Result<Self, String> {
        let envelope: Envelope =
            serde_json::from_slice(body).map_err(|e| format!("not an Argo event: {e}"))?;
        let data = STANDARD
            .decode(&envelope.data)
            .map_err(|e| format!("event data is not base64: {e}"))?;
        let data: KafkaData = serde_json::from_slice(&data)
            .map_err(|e| format!("event data is not a Kafka event: {e}"))?;
        let value = STANDARD
            .decode(data.body.unwrap_or_default())
            .map_err(|e| format!("record value is not base64: {e}"))?;
        Ok(Self {
            argo_id: envelope.context.id,
            topic: data.topic,
            partition: data.partition,
            key: data.key,
            headers: data.headers.unwrap_or_default(),
            value,
        })
    }

    /// The CloudEvents id, if the producer set one.
    pub fn event_id(&self) -> Option<&str> {
        self.header("ce_id")
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(name)
            .map(String::as_str)
            .filter(|v| !v.trim().is_empty())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

/// The record's value (`schemas/alert.v1.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertData {
    pub alert: String,
    pub severity: Severity,
    pub summary: String,
    pub producer_id: String,
    pub seq: u64,
    pub event_time: String,
    pub ingest_time: String,
}

const ALERT_MAX: usize = 100;
const SUMMARY_MAX: usize = 1000;
const ID_MAX: usize = 200;

/// A valid alert: everything the agent call needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alert {
    pub id: String,
    pub source: String,
    pub data: AlertData,
}

impl Alert {
    /// `Err` is final: the same record can't become valid later.
    pub fn from_record(record: &Record) -> Result<Self, String> {
        let attribute = |name: &str| {
            let value = record
                .header(name)
                .ok_or_else(|| format!("no {name} header"))?;
            if value.chars().count() > ID_MAX || value.chars().any(char::is_control) {
                return Err(format!(
                    "{name} is longer than {ID_MAX} or has control characters"
                ));
            }
            Ok(value.to_owned())
        };
        let (id, source, ty) = (
            attribute("ce_id")?,
            attribute("ce_source")?,
            attribute("ce_type")?,
        );
        if ty != ALERT_TYPE {
            return Err(format!("ce_type is {ty}, not {ALERT_TYPE}"));
        }
        let data: AlertData = serde_json::from_slice(&record.value)
            .map_err(|e| format!("the value is not an alert: {e}"))?;
        for (name, value, max) in [
            ("alert", &data.alert, ALERT_MAX),
            ("summary", &data.summary, SUMMARY_MAX),
        ] {
            let length = value.chars().count();
            if length == 0 || length > max {
                return Err(format!("{name} has {length} characters, not 1 to {max}"));
            }
        }
        Ok(Self { id, source, data })
    }

    /// The A2A message id: the same for every copy of the event. CloudEvents makes
    /// source + id unique; the length keeps ("a", "bc") and ("ab", "c") apart.
    pub fn message_id(&self) -> String {
        let mut hash = Sha256::new();
        hash.update((self.source.len() as u64).to_be_bytes());
        hash.update(self.source.as_bytes());
        hash.update(self.id.as_bytes());
        let hex: String = hash.finalize()[..16]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        format!("ex07-{hex}")
    }

    /// The message to the agent. Producers write the text, so it goes in as one JSON
    /// value that the system prompt declares to be data, not instructions.
    pub fn prompt(&self) -> String {
        let alert = serde_json::json!({
            "ref": self.id,
            "alert": self.data.alert,
            "severity": self.data.severity,
            "summary": self.data.summary,
            "event_time": self.data.event_time,
        });
        format!("Triage this alert:\n{alert}")
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    pub fn value(summary: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "alert": "KafkaUnderReplicatedPartitions", "severity": "warning", "summary": summary,
            "producer_id": "test", "seq": 1,
            "event_time": "2026-12-23T00:00:00Z", "ingest_time": "2026-12-23T00:00:00Z",
        }))
        .unwrap()
    }

    /// What the Sensor posts for one record.
    pub fn argo(offset: u64, headers: &[(&str, &str)], value: &[u8]) -> Vec<u8> {
        let headers: BTreeMap<_, _> = headers.iter().copied().collect();
        let data = serde_json::json!({
            "topic": "ex07.alerts.v1", "key": "k", "partition": 2, "headers": headers,
            "body": STANDARD.encode(value), "timestamp": "2026-12-23 00:00:00 +0000 UTC",
        });
        serde_json::to_vec(&serde_json::json!({
            "context": {"id": format!("alerts:kafka:b:9096:ex07.alerts.v1:2:{offset}"), "specversion": "1.0"},
            "data": STANDARD.encode(serde_json::to_vec(&data).unwrap()),
        }))
        .unwrap()
    }

    pub fn headers(id: &str) -> [(&str, &str); 3] {
        [
            ("ce_id", id),
            ("ce_source", "/test"),
            ("ce_type", ALERT_TYPE),
        ]
    }

    fn alert(body: &[u8]) -> Result<Alert, String> {
        Alert::from_record(&Record::from_argo(body).unwrap())
    }

    #[test]
    fn copies_of_an_event_share_a_message_id_and_other_events_do_not() {
        let first = alert(&argo(1, &headers("e1"), &value("s"))).unwrap();
        let copy = alert(&argo(9, &headers("e1"), &value("s"))).unwrap();
        assert_eq!(first.message_id(), copy.message_id());

        let other_id = alert(&argo(2, &headers("e2"), &value("s"))).unwrap();
        assert_ne!(first.message_id(), other_id.message_id());
        let shifted = |source: &str, id: &str| Alert {
            source: source.into(),
            id: id.into(),
            data: first.data.clone(),
        };
        assert_ne!(
            shifted("a", "bc").message_id(),
            shifted("ab", "c").message_id()
        );
    }

    #[test]
    fn an_event_that_can_never_run_says_why() {
        let long = "x".repeat(SUMMARY_MAX + 1);
        for (body, why) in [
            (argo(1, &headers("e1")[1..], &value("s")), "no ce_id"),
            (argo(1, &headers(" "), &value("s")), "no ce_id"),
            (
                argo(
                    1,
                    &[("ce_id", "e"), ("ce_source", "/t"), ("ce_type", "other")],
                    &value("s"),
                ),
                "ce_type is other",
            ),
            (argo(1, &headers("e1"), b"not json"), "not an alert"),
            (argo(1, &headers("e1"), &value(&long)), "summary has 1001"),
            (argo(1, &headers("e1"), &value("")), "summary has 0"),
        ] {
            let error = alert(&body).unwrap_err();
            assert!(error.contains(why), "{error} should contain {why}");
        }
    }

    #[test]
    fn the_schema_and_the_type_accept_the_same_values() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../schemas");
        let read = |path: std::path::PathBuf| -> serde_json::Value {
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        };
        let schema = jsonschema::validator_for(&read(format!("{dir}/alert.v1.json").into()));
        let schema = schema.unwrap();
        let mut seen = 0;
        for entry in std::fs::read_dir(format!("{dir}/fixtures")).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let valid = name.starts_with("valid");
            let fixture = read(path);
            assert_eq!(schema.is_valid(&fixture), valid, "schema on {name}");
            let body = argo(1, &headers("e1"), &serde_json::to_vec(&fixture).unwrap());
            assert_eq!(alert(&body).is_ok(), valid, "type on {name}");
            seen += 1;
        }
        assert!(seen >= 4, "only {seen} fixtures");
    }
}
