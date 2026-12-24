//! The server over HTTP, as agentgateway calls it: stateless JSON-RPC posts with
//! the verified user in two headers.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use team_notes::{CALLER_NAME, CALLER_SUB, MAX_NOTE_CHARS, MAX_NOTES, TeamNotes, app};
use tower::ServiceExt;

const HOST: &str = "team-notes.test:8080";
const ALICE: &[(&str, &str)] = &[(CALLER_SUB, "id-a"), (CALLER_NAME, "alice")];
const BOB: &[(&str, &str)] = &[(CALLER_SUB, "id-b"), (CALLER_NAME, "bob")];

fn notebook() -> Router {
    let server = TeamNotes::new("the first note".into());
    app(server, vec![HOST.to_owned()])
}

async fn post(
    app: &Router,
    host: &str,
    user: &[(&str, &str)],
    method: &str,
    params: Value,
) -> (StatusCode, Value) {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let mut request = Request::post("/mcp")
        .header("host", host)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18");
    for (name, value) in user {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body.to_string())).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, answer)
}

async fn call(app: &Router, user: &[(&str, &str)], tool: &str, arguments: Value) -> Value {
    let params = json!({"name": tool, "arguments": arguments});
    let (status, body) = post(app, HOST, user, "tools/call", params).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

fn text(result: &Value) -> &str {
    result["result"]["content"][0]["text"].as_str().unwrap()
}

#[tokio::test]
async fn only_add_note_is_a_write_tool() {
    let (status, body) = post(&notebook(), HOST, ALICE, "tools/list", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let mut tools: Vec<_> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let read_only = t["annotations"]["readOnlyHint"].as_bool().unwrap();
            (t["name"].as_str().unwrap(), read_only)
        })
        .collect();
    tools.sort();
    assert_eq!(
        tools,
        [("add_note", false), ("list_notes", true), ("whoami", true)]
    );
}

#[tokio::test]
async fn each_request_acts_as_its_own_user() {
    let app = notebook();
    let who = call(&app, ALICE, "whoami", json!({})).await;
    assert_eq!(text(&who), "You are alice (subject id-a).");
    let who = call(&app, BOB, "whoami", json!({})).await;
    assert_eq!(text(&who), "You are bob (subject id-b).");

    let added = call(&app, ALICE, "add_note", json!({"text": "buy milk"})).await;
    assert_eq!(text(&added), "Added note 2 by alice.");
    call(&app, BOB, "add_note", json!({"text": "done"})).await;
    let listed = call(&app, BOB, "list_notes", json!({})).await;
    assert_eq!(
        text(&listed),
        "1. [team-notes] the first note\n2. [alice] buy milk\n3. [bob] done\n"
    );
}

#[tokio::test]
async fn a_call_without_a_complete_verified_user_is_refused() {
    let app = notebook();
    let incomplete: [&[(&str, &str)]; 4] = [
        &[],
        &ALICE[..1],
        &ALICE[1..],
        &[(CALLER_SUB, ""), (CALLER_NAME, "alice")],
    ];
    for user in incomplete {
        for (tool, arguments) in [
            ("whoami", json!({})),
            ("list_notes", json!({})),
            ("add_note", json!({"text": "anonymous"})),
        ] {
            let refused = call(&app, user, tool, arguments).await;
            assert_eq!(refused["error"]["message"], "no verified user", "{tool}");
        }
    }
    let listed = call(&app, ALICE, "list_notes", json!({})).await;
    assert_eq!(text(&listed), "1. [team-notes] the first note\n");
}

#[tokio::test]
async fn refused_notes_leave_the_notebook_unchanged() {
    let app = notebook();
    for bad in ["  ".to_owned(), "x".repeat(MAX_NOTE_CHARS + 1)] {
        let refused = call(&app, ALICE, "add_note", json!({"text": bad})).await;
        assert_eq!(refused["error"]["code"], -32602);
    }
    let listed = call(&app, ALICE, "list_notes", json!({})).await;
    assert_eq!(text(&listed), "1. [team-notes] the first note\n");

    for _ in 1..MAX_NOTES {
        call(&app, ALICE, "add_note", json!({"text": "n"})).await;
    }
    let full = call(&app, ALICE, "add_note", json!({"text": "one too many"})).await;
    assert_eq!(full["error"]["message"], "the notebook is full");
}

#[tokio::test]
async fn an_unknown_host_header_is_refused() {
    let (status, _) = post(&notebook(), "evil.example", ALICE, "tools/list", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}
