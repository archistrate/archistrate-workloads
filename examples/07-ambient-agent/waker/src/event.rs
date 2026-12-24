//! From what the Sensor posts to the alert the agent sees.
//!
//! The Sensor sends Argo Events' whole event: `{"context": {...}, "data": "<base64>"}`.
//! `data` is the Kafka EventSource's JSON: topic, partition, key, headers and the
//! record's value, base64 again (`jsonBody: false`, because with `true` the EventSource
//! drops a value that isn't JSON, and nobody would ever see it).
//!
//! A tick of the schedule (calendar EventSource) arrives in the same envelope. It becomes
//! the record that a producer would have sent, so everything after that is shared.

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, TimeDelta, Timelike, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const ALERT_TYPE: &str = "dev.archistrate.ex07.alert.v1";

/// `ce_source` of a tick: this, then `<EventSource>/<event>`.
pub const SCHEDULE_SOURCE: &str = "/ex-07-ambient-agent/schedule/";

/// One Kafka record, as the EventSource saw it, or a tick in the same form.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Record {
    /// Argo's event id: `<source>:<event>:<broker>:<topic>:<partition>:<offset>`, or
    /// random for a tick.
    pub argo_id: String,
    /// From the calendar EventSource, not from the topic.
    pub scheduled: bool,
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
    /// The kind of EventSource. Argo Events sets it; a producer can't.
    #[serde(default, rename = "type")]
    ty: String,
    /// The EventSource's name.
    #[serde(default)]
    source: String,
    /// The event's name in the EventSource.
    #[serde(default)]
    subject: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CalendarData {
    event_time: String,
    #[serde(default)]
    metadata: Option<BTreeMap<String, String>>,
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
        if envelope.context.ty == "calendar" {
            return Self::from_tick(envelope.context, &data);
        }
        let data: KafkaData = serde_json::from_slice(&data)
            .map_err(|e| format!("event data is not a Kafka event: {e}"))?;
        let value = STANDARD
            .decode(data.body.unwrap_or_default())
            .map_err(|e| format!("record value is not base64: {e}"))?;
        Ok(Self {
            argo_id: envelope.context.id,
            scheduled: false,
            topic: data.topic,
            partition: data.partition,
            key: data.key,
            headers: data.headers.unwrap_or_default(),
            value,
        })
    }

    /// The alert that the schedule raises. Argo gives every tick a random id, so the event
    /// id is the slot the tick stands for. All that reaches the prompt comes from the slot
    /// and the manifest: kagent refuses a repeated message id with a different text.
    fn from_tick(context: Context, data: &[u8]) -> Result<Self, String> {
        let data: CalendarData = serde_json::from_slice(data)
            .map_err(|e| format!("event data is not a calendar event: {e}"))?;
        let metadata = data.metadata.unwrap_or_default();
        let slot = slot(&data.event_time, metadata.get("at").map(String::as_str))?
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let id = format!("{}-{slot}", context.subject);
        let source = format!("{SCHEDULE_SOURCE}{}/{}", context.source, context.subject);
        let value = serde_json::json!({
            "alert": metadata.get("alert"),
            "severity": Severity::Info,
            "summary": metadata.get("summary"),
            "producer_id": format!("eventsource/{}", context.source),
            "seq": 0,
            "event_time": slot,
            "ingest_time": Utc::now().to_rfc3339(),
        });
        let headers = [
            ("ce_id", id.as_str()),
            ("ce_source", &source),
            ("ce_type", ALERT_TYPE),
        ];
        Ok(Self {
            argo_id: context.id,
            scheduled: true,
            headers: headers.map(|(k, v)| (k.into(), v.into())).into(),
            key: id,
            value: value.to_string().into_bytes(),
            ..Self::default()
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

/// The slot a tick stands for: `at` if the manifest sets it (verify.sh does), or else the
/// nearest minute, which is as fine as cron gets. Not the minute it fired in: when the
/// clock is set back a moment before the hour, the EventSource fires at 05:59:59 and
/// again at 06:00:00.
fn slot(event_time: &str, at: Option<&str>) -> Result<DateTime<Utc>, String> {
    if let Some(at) = at {
        return DateTime::parse_from_rfc3339(at)
            .map(|t| t.to_utc())
            .map_err(|e| format!("metadata.at {at:?}: {e}"));
    }
    // Go's Time.String(): "2026-12-28 06:00:00.000351 +0000 UTC m=+123.4".
    let fields: Vec<&str> = event_time.split(' ').take(3).collect();
    DateTime::parse_from_str(&fields.join(" "), "%Y-%m-%d %H:%M:%S%.f %z")
        .ok()
        .and_then(|t| {
            let t = t.to_utc() + TimeDelta::seconds(30);
            t.with_second(0)?.with_nanosecond(0)
        })
        .ok_or_else(|| format!("eventTime {event_time:?} is not a time"))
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
        // Otherwise a producer could take a tick's id and message id before the tick does.
        if source.starts_with(SCHEDULE_SOURCE) && !record.scheduled {
            return Err(format!("ce_source {SCHEDULE_SOURCE} is the schedule's"));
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

    /// What the Sensor posts for a tick, in the form Argo Events 1.9.11 sends it.
    pub fn tick(argo_id: &str, time: &str, extra: &[(&str, &str)]) -> Vec<u8> {
        let mut metadata = BTreeMap::from([("alert", "ScheduledReview"), ("summary", "Check it")]);
        metadata.extend(extra.iter().copied());
        let data = serde_json::json!({"eventTime": time, "metadata": metadata});
        serde_json::to_vec(&serde_json::json!({
            "context": {
                "id": argo_id, "source": "schedule", "specversion": "1.0", "type": "calendar",
                "datacontenttype": "application/json", "subject": "review", "time": "2026-12-28T06:00:00Z",
            },
            "data": STANDARD.encode(serde_json::to_vec(&data).unwrap()),
        }))
        .unwrap()
    }

    #[test]
    fn ticks_of_one_slot_are_one_event_and_the_next_slot_is_another() {
        let on_time = "2026-12-28 06:00:00.000351 +0000 UTC m=+123.456";
        let first = alert(&tick("a", on_time, &[])).unwrap();
        assert_eq!(first.id, "review-2026-12-28T06:00:00Z");
        assert_eq!(first.data.event_time, "2026-12-28T06:00:00Z");
        for (same, time) in [
            ("a moment early", "2026-12-28 05:59:59.998 +0000 UTC m=+1.5"),
            ("late", "2026-12-28 06:00:20.5 +0000 UTC m=+1.5"),
            ("no fraction", "2026-12-28 06:00:00 +0000 UTC"),
            ("another zone", "2026-12-28 07:00:00.1 +0100 CET m=+1.5"),
        ] {
            let again = alert(&tick("b", time, &[])).unwrap();
            assert_eq!(again.message_id(), first.message_id(), "{same}");
            // kagent refuses the same message id with another text.
            assert_eq!(again.prompt(), first.prompt(), "{same}");
        }
        let next = alert(&tick("c", "2027-01-04 06:00:00.1 +0000 UTC m=+9.5", &[])).unwrap();
        assert_ne!(next.message_id(), first.message_id());
    }

    #[test]
    fn a_fixed_slot_makes_every_tick_the_same_event() {
        let at = [("at", "2026-12-24T03:04:05Z")];
        let first = alert(&tick("a", "2026-12-24 03:04:20.1 +0000 UTC m=+1.5", &at)).unwrap();
        let later = alert(&tick("b", "2026-12-24 03:09:35.1 +0000 UTC m=+1.5", &at)).unwrap();
        assert_eq!(first.id, "review-2026-12-24T03:04:05Z");
        assert_eq!(first.message_id(), later.message_id());
        assert_eq!(first.prompt(), later.prompt());
    }

    #[test]
    fn a_broken_schedule_says_why() {
        for (body, why) in [
            (tick("a", "yesterday", &[]), "is not a time"),
            (
                tick("a", "2026-12-28 06:00:00 +0000 UTC", &[("at", "soon")]),
                "metadata.at",
            ),
        ] {
            let error = Record::from_argo(&body).unwrap_err();
            assert!(error.contains(why), "{error} should contain {why}");
        }
        let empty = tick("a", "2026-12-28 06:00:00 +0000 UTC", &[("summary", "")]);
        assert!(alert(&empty).unwrap_err().contains("summary has 0"));
    }

    #[test]
    fn a_producer_cannot_pass_for_the_schedule() {
        let source = format!("{SCHEDULE_SOURCE}schedule/review");
        let forged = [
            ("ce_id", "review-2026-12-28T06:00:00Z"),
            ("ce_source", source.as_str()),
            ("ce_type", ALERT_TYPE),
        ];
        let error = alert(&argo(1, &forged, &value("s"))).unwrap_err();
        assert!(error.contains("the schedule's"), "{error}");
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
