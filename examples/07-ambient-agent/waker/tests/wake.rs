//! The waker against a fake Keycloak and a fake kagent that, like kagent 1.0, starts one
//! run per message id. Requests are what the Sensor sends.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use waker::agent::Agent;
use waker::dlq::{DeadLetter, DeadLetters};
use waker::server::app;
use waker::token::TokenSource;

#[derive(Default)]
struct Fake {
    tokens: AtomicUsize,
    /// message id -> task id and text: the runs that cost money.
    runs: Mutex<HashMap<String, (String, String)>>,
    /// Statuses to answer before behaving normally.
    failures: Mutex<Vec<StatusCode>>,
    /// How runs end, if not completed.
    state: Mutex<Option<&'static str>>,
    /// Lose the answer of the next run, after it started.
    lose_answer: AtomicBool,
    refused_token: Mutex<Option<&'static str>>,
}

async fn token(State(fake): State<Arc<Fake>>) -> Json<Value> {
    let n = fake.tokens.fetch_add(1, Ordering::SeqCst);
    Json(json!({"access_token": format!("token-{n}"), "expires_in": 300}))
}

async fn agent(
    State(fake): State<Arc<Fake>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let token = headers["authorization"].to_str().unwrap();
    let token = token.strip_prefix("Bearer ").unwrap();
    if *fake.refused_token.lock().unwrap() == Some(token) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if let Some(status) = fake.failures.lock().unwrap().pop() {
        return Err(status);
    }
    assert_eq!(body["method"], "SendMessage");
    let message_id = body["params"]["message"]["messageId"].as_str().unwrap();
    let text = body["params"]["message"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    let (task, first_text) = {
        let mut runs = fake.runs.lock().unwrap();
        let next = (format!("task-{}", runs.len() + 1), text.to_owned());
        runs.entry(message_id.to_owned()).or_insert(next).clone()
    };
    if text != first_text {
        let error = json!({"code": -32600, "message": "message ID was already used"});
        return Ok(Json(json!({"jsonrpc": "2.0", "id": 1, "error": error})));
    }
    if fake.lose_answer.swap(false, Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    let state = fake.state.lock().unwrap().unwrap_or("TASK_STATE_COMPLETED");
    Ok(Json(json!({
        "jsonrpc": "2.0", "id": 1, "result": {"task": {"id": task, "status": {"state": state}}},
    })))
}

#[derive(Clone, Default)]
struct Letters {
    written: Arc<Mutex<Vec<Value>>>,
    broken: Arc<AtomicBool>,
}

impl DeadLetters for Letters {
    async fn write(&self, letter: &DeadLetter) -> Result<(), String> {
        if self.broken.load(Ordering::SeqCst) {
            return Err("broker down".into());
        }
        self.written.lock().unwrap().push(letter.value.clone());
        Ok(())
    }
}

struct Setup {
    fake: Arc<Fake>,
    letters: Letters,
    waker: String,
    http: reqwest::Client,
}

async fn listen(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

async fn setup() -> Setup {
    let fake = Arc::new(Fake::default());
    let backend = Router::new()
        .route("/token", post(token))
        .route("/agent", post(agent))
        .with_state(fake.clone());
    let backend = listen(backend).await;
    let http = reqwest::Client::new();
    let tokens = TokenSource::new(
        http.clone(),
        format!("{backend}/token"),
        "waker".into(),
        "secret".into(),
    );
    let agent = Agent::new(format!("{backend}/agent"), Duration::from_secs(1), tokens).unwrap();
    let letters = Letters::default();
    let waker = listen(app(agent, letters.clone())).await;
    Setup {
        fake,
        letters,
        waker,
        http,
    }
}

/// The Sensor's request for the record at `offset`.
fn event(offset: u64, id: &str, value: &str) -> Value {
    let data = json!({
        "topic": "ex07.alerts.v1", "partition": 0, "key": id, "body": STANDARD.encode(value),
        "headers": {"ce_id": id, "ce_source": "/test", "ce_type": "dev.archistrate.ex07.alert.v1"},
    });
    json!({"context": {"id": format!("argo:{offset}")}, "data": STANDARD.encode(data.to_string())})
}

fn alert(offset: u64, id: &str) -> Value {
    let value = json!({
        "alert": "DiskFull", "severity": "critical", "summary": "full", "producer_id": "t", "seq": 1,
        "event_time": "2026-12-23T00:00:00Z", "ingest_time": "2026-12-23T00:00:00Z",
    });
    event(offset, id, &value.to_string())
}

/// The Sensor's request for a tick of the schedule: a new Argo id every time.
fn tick(argo_id: &str, time: &str) -> Value {
    let data = json!({
        "eventTime": time, "metadata": {"alert": "ScheduledReview", "summary": "Check it"},
    });
    json!({
        "context": {"id": argo_id, "type": "calendar", "source": "schedule", "subject": "review"},
        "data": STANDARD.encode(data.to_string()),
    })
}

impl Setup {
    async fn post(&self, path: &str, event: &Value) -> (u16, Value) {
        let url = format!("{}{path}", self.waker);
        let response = self.http.post(url).json(event).send().await.unwrap();
        (response.status().as_u16(), response.json().await.unwrap())
    }

    fn runs(&self) -> usize {
        self.fake.runs.lock().unwrap().len()
    }

    fn letters(&self) -> Vec<Value> {
        self.letters.written.lock().unwrap().clone()
    }
}

fn completed(task: &str) -> (u16, Value) {
    (200, json!({"outcome": "completed", "task_id": task}))
}

fn dead_lettered(reason: &str) -> (u16, Value) {
    (200, json!({"outcome": "dead_lettered", "reason": reason}))
}

fn retry(reason: &str) -> (u16, Value) {
    (503, json!({"outcome": "retry", "reason": reason}))
}

#[tokio::test]
async fn a_duplicate_event_gets_the_first_run() {
    let s = setup().await;
    assert_eq!(s.post("/wake", &alert(1, "e1")).await, completed("task-1"));
    assert_eq!(s.post("/wake", &alert(2, "e1")).await, completed("task-1"));
    assert_eq!(s.post("/wake", &alert(3, "e2")).await, completed("task-2"));
    assert_eq!(s.runs(), 2);
    assert_eq!(s.fake.tokens.load(Ordering::SeqCst), 1, "one token for all");
    assert!(s.letters().is_empty());
}

#[tokio::test]
async fn a_slot_of_the_schedule_is_one_run_however_often_it_ticks() {
    let s = setup().await;
    let early = tick("a", "2026-12-28 05:59:59.999 +0000 UTC m=+9.1");
    let on_time = tick("b", "2026-12-28 06:00:00.001 +0000 UTC m=+9.2");
    let next_week = tick("c", "2027-01-04 06:00:00.001 +0000 UTC m=+9.3");
    assert_eq!(s.post("/wake", &early).await, completed("task-1"));
    assert_eq!(s.post("/wake", &on_time).await, completed("task-1"));
    assert_eq!(s.post("/wake", &next_week).await, completed("task-2"));
    assert_eq!(s.runs(), 2);
}

#[tokio::test]
async fn a_tick_that_used_up_its_retries_is_dead_lettered_with_its_slot() {
    let s = setup().await;
    let tick = tick("a", "2026-12-28 06:00:00.001 +0000 UTC m=+9.2");
    *s.fake.failures.lock().unwrap() = vec![StatusCode::TOO_MANY_REQUESTS];
    assert_eq!(s.post("/wake", &tick).await, retry("rate_limited"));
    assert_eq!(
        s.post("/dead-letter", &tick).await,
        dead_lettered("retries_used_up")
    );
    assert_eq!(s.letters()[0]["event"]["id"], "review-2026-12-28T06:00:00Z");
    assert_eq!(s.runs(), 0);
}

#[tokio::test]
async fn a_retry_after_a_lost_answer_does_not_start_a_second_run() {
    let s = setup().await;
    s.fake.lose_answer.store(true, Ordering::SeqCst);
    assert_eq!(s.post("/wake", &alert(1, "e1")).await, retry("timeout"));
    assert_eq!(s.post("/wake", &alert(1, "e1")).await, completed("task-1"));
    assert_eq!(s.runs(), 1);
}

#[tokio::test]
async fn used_up_retries_become_a_dead_letter_that_names_the_last_failure() {
    let s = setup().await;
    *s.fake.failures.lock().unwrap() = vec![StatusCode::TOO_MANY_REQUESTS; 2];
    for _ in 0..2 {
        assert_eq!(
            s.post("/wake", &alert(7, "e1")).await,
            retry("rate_limited")
        );
    }
    assert!(s.letters().is_empty(), "the Sensor decides when to give up");
    assert_eq!(
        s.post("/dead-letter", &alert(7, "e1")).await,
        dead_lettered("retries_used_up")
    );
    let letters = s.letters();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0]["event"]["id"], "e1");
    let detail = letters[0]["detail"].as_str().unwrap();
    assert!(detail.starts_with("rate_limited"), "{detail}");
    assert_eq!(s.runs(), 0);
}

#[tokio::test]
async fn what_a_retry_cannot_fix_is_dead_lettered_at_once() {
    let s = setup().await;
    assert_eq!(
        s.post("/wake", &event(1, "e1", "not json")).await,
        dead_lettered("invalid_event")
    );
    assert_eq!(s.runs(), 0, "an invalid event never reaches the agent");
    assert_eq!(s.letters()[0]["event"]["value"], "not json");

    *s.fake.state.lock().unwrap() = Some("TASK_STATE_FAILED");
    assert_eq!(
        s.post("/wake", &alert(2, "e2")).await,
        dead_lettered("agent_failed")
    );
    assert_eq!(s.letters()[1]["task_id"], "task-1");
}

#[tokio::test]
async fn an_event_is_not_done_until_its_dead_letter_is_stored() {
    let s = setup().await;
    let invalid = event(1, "e1", "not json");
    s.letters.broken.store(true, Ordering::SeqCst);
    for path in ["/wake", "/dead-letter"] {
        assert_eq!(s.post(path, &invalid).await, retry("dead_letter_topic"));
    }
    s.letters.broken.store(false, Ordering::SeqCst);
    assert_eq!(
        s.post("/wake", &invalid).await,
        dead_lettered("invalid_event")
    );
    assert_eq!(s.letters().len(), 1);
}

#[tokio::test]
async fn a_refused_token_is_renewed_for_the_next_try() {
    let s = setup().await;
    *s.fake.refused_token.lock().unwrap() = Some("token-0");
    assert_eq!(s.post("/wake", &alert(1, "e1")).await, retry("unavailable"));
    assert_eq!(s.post("/wake", &alert(1, "e1")).await, completed("task-1"));
}
