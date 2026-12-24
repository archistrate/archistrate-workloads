//! What the Sensor calls.
//!
//! | Path | Called by | 200 means | 503 means |
//! |---|---|---|---|
//! | `POST /wake` | the trigger, for every event | done: the run completed, or the event is in the dead-letter topic | try again |
//! | `POST /dead-letter` | `dlqTrigger`, when the retries are used up | the event is in the dead-letter topic | try again |

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::agent::{Agent, Outcome, short};
use crate::dlq::{DeadLetter, DeadLetters};
use crate::event::{Alert, Record};

/// A 1 MiB Kafka record is base64-encoded twice on its way here.
const BODY_MAX: usize = 4 * 1024 * 1024;
const LAST_FAILURES_MAX: usize = 1000;

struct Waker<D> {
    agent: Agent,
    dead_letters: D,
    /// Why the last try of an event failed, by Argo event id: a hint for its dead letter.
    /// A restart loses only the hint.
    last_failures: Mutex<HashMap<String, String>>,
}

type Answer = (StatusCode, Json<Value>);

pub fn app<D: DeadLetters>(agent: Agent, dead_letters: D) -> Router {
    let waker = Arc::new(Waker {
        agent,
        dead_letters,
        last_failures: Mutex::default(),
    });
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/wake", post(wake::<D>))
        .route("/dead-letter", post(dead_letter::<D>))
        .layer(DefaultBodyLimit::max(BODY_MAX))
        .with_state(waker)
}

async fn wake<D: DeadLetters>(State(waker): State<Arc<Waker<D>>>, body: Bytes) -> Answer {
    let record = match Record::from_argo(&body) {
        Ok(record) => record,
        Err(e) => return waker.bury(DeadLetter::unreadable(&body, &e)).await,
    };
    let alert = match Alert::from_record(&record) {
        Ok(alert) => alert,
        Err(e) => {
            let letter = DeadLetter::new(&record, "invalid_event", &e, None);
            return waker.bury(letter).await;
        }
    };
    let event_id = &alert.id;
    let argo_id = &record.argo_id;
    let message_id = alert.message_id();
    let started = Instant::now();
    let outcome = waker.agent.run(&alert).await;
    let ms = started.elapsed().as_millis() as u64;
    match outcome {
        Outcome::Completed { task_id, reply } => {
            waker.failures().remove(argo_id);
            let reply = short(&reply);
            tracing::info!(
                event_id,
                argo_id,
                message_id,
                task_id,
                ms,
                reply,
                "completed"
            );
            let body = json!({"outcome": "completed", "task_id": task_id});
            (StatusCode::OK, Json(body))
        }
        Outcome::Permanent {
            reason,
            detail,
            task_id,
        } => {
            let letter = DeadLetter::new(&record, reason, &detail, task_id.as_deref());
            waker.bury(letter).await
        }
        Outcome::Transient { reason, detail } => {
            tracing::warn!(event_id, argo_id, message_id, reason, detail, ms, "retry");
            let mut failures = waker.failures();
            if failures.len() >= LAST_FAILURES_MAX {
                failures.clear();
            }
            failures.insert(argo_id.clone(), format!("{reason}: {detail}"));
            retry(reason)
        }
    }
}

async fn dead_letter<D: DeadLetters>(State(waker): State<Arc<Waker<D>>>, body: Bytes) -> Answer {
    let letter = match Record::from_argo(&body) {
        Ok(record) => {
            let last = waker.failures().get(&record.argo_id).cloned();
            let detail = last.unwrap_or_else(|| "the last failure is not known".into());
            DeadLetter::new(&record, "retries_used_up", &detail, None)
        }
        Err(e) => DeadLetter::unreadable(&body, &e),
    };
    waker.bury(letter).await
}

impl<D: DeadLetters> Waker<D> {
    fn failures(&self) -> MutexGuard<'_, HashMap<String, String>> {
        self.last_failures.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn bury(&self, letter: DeadLetter) -> Answer {
        let written = self.dead_letters.write(&letter).await;
        let DeadLetter {
            key: event_id,
            argo_id,
            reason,
            detail,
            ..
        } = letter;
        if let Err(error) = written {
            tracing::error!(event_id, argo_id, reason, error, "dead letter not written");
            return retry("dead_letter_topic");
        }
        self.failures().remove(&argo_id);
        tracing::warn!(event_id, argo_id, reason, detail, "dead-lettered");
        let body = json!({"outcome": "dead_lettered", "reason": reason});
        (StatusCode::OK, Json(body))
    }
}

fn retry(reason: &str) -> Answer {
    let body = json!({"outcome": "retry", "reason": reason});
    (StatusCode::SERVICE_UNAVAILABLE, Json(body))
}
