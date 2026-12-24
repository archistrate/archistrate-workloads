//! One A2A `SendMessage` to the agent, and what its answer means.

use std::time::Duration;

use serde_json::{Value, json};

use crate::event::Alert;
use crate::token::{TokenSource, chain};

/// Whether trying the same event again can help.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The agent finished its run (this one, or the first run of a duplicate).
    Completed { task_id: String, reply: String },
    /// Final: the run failed, or the request will always be refused.
    Permanent {
        reason: &'static str,
        detail: String,
        task_id: Option<String>,
    },
    /// Worth a retry with the same message id. If the agent did start, the retry gets
    /// that run's task, not a second run.
    Transient {
        reason: &'static str,
        detail: String,
    },
}

fn transient(reason: &'static str, detail: impl Into<String>) -> Outcome {
    Outcome::Transient {
        reason,
        detail: detail.into(),
    }
}

fn permanent(reason: &'static str, detail: impl Into<String>) -> Outcome {
    Outcome::Permanent {
        reason,
        detail: detail.into(),
        task_id: None,
    }
}

pub struct Agent {
    http: reqwest::Client,
    url: String,
    tokens: TokenSource,
}

impl Agent {
    /// `url` is the agent's route on agentgateway; `timeout` covers the whole run.
    pub fn new(url: String, timeout: Duration, tokens: TokenSource) -> reqwest::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()?;
        Ok(Self { http, url, tokens })
    }

    pub async fn run(&self, alert: &Alert) -> Outcome {
        let token = match self.tokens.get().await {
            Ok(token) => token,
            Err(e) => return transient("no_token", e),
        };
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": "SendMessage",
            "params": {"message": {
                "messageId": alert.message_id(),
                "role": "ROLE_USER",
                "parts": [{"text": alert.prompt()}],
            }},
        });
        let sent = self
            .http
            .post(&self.url)
            .bearer_auth(token)
            .header("A2A-Version", "1.0")
            .json(&body)
            .send()
            .await;
        let (status, text) = match sent {
            Ok(response) => {
                let status = response.status().as_u16();
                match response.text().await {
                    Ok(text) => (status, text),
                    Err(e) => return transient("connection", chain(&e)),
                }
            }
            Err(e) if e.is_timeout() => return transient("timeout", chain(&e)),
            Err(e) => return transient("connection", chain(&e)),
        };
        if status == 401 {
            self.tokens.forget().await;
        }
        classify(status, &text)
    }
}

/// JSON-RPC errors that say the request itself is wrong: invalid request, unknown
/// method, invalid params. kagent also answers -32600 when a message id was used for a
/// different request.
const FINAL_RPC_ERRORS: [i64; 3] = [-32600, -32601, -32602];

/// What an answer means. A failed run arrives as HTTP 200, which is why a Sensor can't
/// call the agent itself: it looks only at the status code.
pub fn classify(status: u16, body: &str) -> Outcome {
    match status {
        200 => {}
        429 => return transient("rate_limited", "agentgateway answered 429"),
        // 401: the token is renewed for the next try. 404: the route isn't there (yet).
        401 | 404 | 408 | 500..=599 => {
            return transient("unavailable", format!("HTTP {status}: {}", short(body)));
        }
        _ => return permanent("refused", format!("HTTP {status}: {}", short(body))),
    }
    let Ok(answer) = serde_json::from_str::<Value>(body) else {
        return transient("unavailable", format!("not JSON: {}", short(body)));
    };
    if let Some(error) = answer.get("error").filter(|e| !e.is_null()) {
        let code = error["code"].as_i64().unwrap_or_default();
        let detail = format!(
            "A2A error {code}: {}",
            short(error["message"].as_str().unwrap_or_default())
        );
        return if FINAL_RPC_ERRORS.contains(&code) {
            permanent("refused", detail)
        } else {
            transient("agent_error", detail)
        };
    }
    let task = &answer["result"]["task"];
    let state = task["status"]["state"].as_str().unwrap_or_default();
    let task_id = task["id"].as_str().unwrap_or_default().to_owned();
    match state {
        "TASK_STATE_COMPLETED" => Outcome::Completed {
            task_id,
            reply: reply(task),
        },
        "TASK_STATE_SUBMITTED" | "TASK_STATE_WORKING" => {
            transient("still_running", format!("task {task_id} is {state}"))
        }
        "TASK_STATE_FAILED" | "TASK_STATE_REJECTED" | "TASK_STATE_CANCELED" => Outcome::Permanent {
            reason: "agent_failed",
            detail: format!("{state}: {}", short(&reply(task))),
            task_id: Some(task_id),
        },
        // Nobody is there to answer the agent's question or approve its tool call.
        "TASK_STATE_INPUT_REQUIRED" | "TASK_STATE_AUTH_REQUIRED" => Outcome::Permanent {
            reason: "needs_a_human",
            detail: format!("{state}: {}", short(&reply(task))),
            task_id: Some(task_id),
        },
        _ => transient("unavailable", format!("no task in: {}", short(body))),
    }
}

fn reply(task: &Value) -> String {
    let artifacts = task["artifacts"].as_array().into_iter().flatten();
    artifacts
        .chain(std::iter::once(&task["status"]["message"]))
        .flat_map(|part| part["parts"].as_array().into_iter().flatten())
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn short(text: &str) -> String {
    const MAX: usize = 500;
    match text.char_indices().nth(MAX) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(state: &str) -> String {
        json!({"jsonrpc": "2.0", "id": 1, "result": {"task": {
            "id": "t1", "status": {"state": state},
            "artifacts": [{"parts": [{"text": "line 1"}, {"text": "line 2"}]}],
        }}})
        .to_string()
    }

    fn error(code: i64) -> String {
        json!({"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": "m"}}).to_string()
    }

    #[test]
    fn a_completed_task_is_the_only_success() {
        assert_eq!(
            classify(200, &task("TASK_STATE_COMPLETED")),
            Outcome::Completed {
                task_id: "t1".into(),
                reply: "line 1\nline 2".into()
            }
        );
    }

    #[test]
    fn a_run_that_failed_is_not_retried_although_it_is_http_200() {
        for (state, expected) in [
            ("TASK_STATE_FAILED", "agent_failed"),
            ("TASK_STATE_REJECTED", "agent_failed"),
            ("TASK_STATE_CANCELED", "agent_failed"),
            ("TASK_STATE_INPUT_REQUIRED", "needs_a_human"),
            ("TASK_STATE_AUTH_REQUIRED", "needs_a_human"),
        ] {
            match classify(200, &task(state)) {
                Outcome::Permanent {
                    reason, task_id, ..
                } => {
                    assert_eq!((reason, task_id.as_deref()), (expected, Some("t1")));
                }
                other => panic!("{state}: {other:?}"),
            }
        }
    }

    #[test]
    fn answers_worth_a_retry() {
        for (status, body, expected) in [
            (429, String::new(), "rate_limited"),
            (401, String::new(), "unavailable"),
            (404, String::new(), "unavailable"),
            (503, String::new(), "unavailable"),
            (200, "<html>".into(), "unavailable"),
            (200, "{}".into(), "unavailable"),
            (200, task("TASK_STATE_WORKING"), "still_running"),
            // Internal error, and "input was not accepted" (unsupported operation).
            (200, error(-32603), "agent_error"),
            (200, error(-32004), "agent_error"),
        ] {
            match classify(status, &body) {
                Outcome::Transient { reason, .. } => assert_eq!(reason, expected),
                other => panic!("{status} {body}: {other:?}"),
            }
        }
    }

    #[test]
    fn refusals_are_final() {
        for (status, body) in [
            (400, String::new()),
            (403, String::new()),
            (302, String::new()),
            (200, error(-32600)),
            (200, error(-32602)),
        ] {
            match classify(status, &body) {
                Outcome::Permanent { reason, .. } => assert_eq!(reason, "refused"),
                other => panic!("{status} {body}: {other:?}"),
            }
        }
    }
}
