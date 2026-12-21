//! The audit trail of the console's admin actions (DESIGN §5, K.3): one
//! `audit.v1` record per action on `ex11.lab.audit.v1`, keyed by the target,
//! with CloudEvents headers (workloads ADR 0003). Refused attempts are recorded
//! too (`denied`), so the topic shows who tried what.

use std::time::Duration;

use anyhow::{Context, Result};
use ex11_common::cloudevents::{CloudEvent, ce_type};
use ex11_common::events::AuditRecord;
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::topics;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::Value;

use crate::auth::User;

/// The BFF's producer: audit records and the messages an admin produces to
/// scratch topics. Idempotent, acks=all, no linger (one record per request).
pub fn producer(env: &KafkaEnv) -> Result<FutureProducer> {
    env.producer(&ProducerSettings {
        acks: Acks::All,
        idempotence: true,
        linger_ms: 5,
        transactional_id: None,
    })?
    .set("message.timeout.ms", "15000")
    .create()
    .context("creating the Kafka producer")
}

/// `ok`, `error` (Kafka or the input refused it) or `denied` (role or console policy).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Error,
    Denied,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Error => "error",
            Outcome::Denied => "denied",
        }
    }
}

/// One action, before its result is known.
#[derive(Debug, Clone)]
pub struct Action {
    /// Kebab-case, e.g. `create-topic`, `delete-records`.
    pub name: &'static str,
    /// `topic/<name>`, `topic/<name>/partition/<p>` or `group/<id>`.
    pub target: String,
    /// The request, minus bulky values. Always an object (audit.v1).
    pub parameters: Value,
}

pub struct Auditor {
    producer: FutureProducer,
    source: String,
}

impl Auditor {
    pub fn new(producer: FutureProducer) -> Self {
        let pod = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into());
        Self {
            producer,
            source: format!("/ex-11-kafka-markets/kafka-console/{pod}"),
        }
    }

    pub fn producer(&self) -> &FutureProducer {
        &self.producer
    }

    /// Write the record and wait for the broker's ack.
    pub async fn write(
        &self,
        user: &User,
        action: &Action,
        outcome: Outcome,
        before: Option<Value>,
        after: Option<Value>,
        message: Option<String>,
    ) -> Result<()> {
        let rec = record(user, action, outcome, before, after, message);
        let value = serde_json::to_vec(&rec)?;
        let id = format!("{}:{}:{}", rec.at, rec.action, rec.target);
        let ty = ce_type("lab", "audit", 1);
        let headers = CloudEvent {
            id: &id,
            source: &self.source,
            ty: &ty,
            time: &rec.at,
            schema: "audit.v1.json",
        }
        .headers();
        self.producer
            .send(
                FutureRecord::to(topics::AUDIT)
                    .key(&rec.target)
                    .payload(&value)
                    .headers(headers),
                Duration::from_secs(15),
            )
            .await
            .map_err(|(e, _)| anyhow::anyhow!("writing to {}: {e}", topics::AUDIT))?;
        tracing::info!(
            user = rec.username,
            action = rec.action,
            target = rec.target,
            result = rec.result,
            "audited"
        );
        Ok(())
    }
}

fn record(
    user: &User,
    action: &Action,
    outcome: Outcome,
    before: Option<Value>,
    after: Option<Value>,
    message: Option<String>,
) -> AuditRecord {
    let parameters = match &action.parameters {
        Value::Object(_) => action.parameters.clone(),
        _ => Value::Object(Default::default()),
    };
    AuditRecord {
        at: ex11_common::now(),
        sub: non_empty(&user.sub),
        username: non_empty(&user.username),
        roles: user.roles.clone(),
        action: action.name.to_owned(),
        target: action.target.clone(),
        parameters,
        before,
        after,
        result: outcome.as_str().to_owned(),
        // audit.v1 caps the message at 4096 characters.
        message: message.map(|m| m.chars().take(4096).collect()),
    }
}

/// audit.v1 requires non-empty `sub` and `username`.
fn non_empty(s: &str) -> String {
    if s.is_empty() {
        "unknown".into()
    } else {
        s.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn user(admin: bool) -> User {
        User {
            sub: "u-1".into(),
            username: "alice".into(),
            roles: vec![if admin { "kafka-admin" } else { "kafka-viewer" }.into()],
            viewer: true,
            admin,
        }
    }

    #[test]
    fn records_validate_against_audit_v1() {
        let v = ex11_common::schemas::validator("audit.v1").unwrap();
        let action = Action {
            name: "delete-records",
            target: "topic/ex11.scratch.g6/partition/0".into(),
            parameters: json!({"before_offset": 5000}),
        };
        let ok = record(
            &user(true),
            &action,
            Outcome::Ok,
            Some(json!({"log_start_offset": 0})),
            Some(json!({"log_start_offset": 5000})),
            None,
        );
        ex11_common::schemas::check(&v, &serde_json::to_value(ok).unwrap()).unwrap();
        // A refused viewer, no parameters, an over-long message: still valid.
        let denied = record(
            &User {
                sub: String::new(),
                ..user(false)
            },
            &Action {
                parameters: Value::Null,
                ..action
            },
            Outcome::Denied,
            None,
            None,
            Some("x".repeat(5000)),
        );
        let denied = serde_json::to_value(denied).unwrap();
        ex11_common::schemas::check(&v, &denied).unwrap();
        assert_eq!(denied["result"], "denied");
        assert_eq!(denied["parameters"], json!({}));
    }
}
