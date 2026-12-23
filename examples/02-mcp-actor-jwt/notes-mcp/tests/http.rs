//! The server over HTTP, as agentgateway calls it: stateless JSON-RPC posts.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use notes_mcp::{CALLER_HEADER, MAX_NOTE_CHARS, MAX_NOTES, NotesServer, app};
use serde_json::{Value, json};
use tower::ServiceExt;

const HOST: &str = "notes-mcp.test:8080";

fn notebook() -> Router {
    app(
        NotesServer::new("the first note".into()),
        vec![HOST.to_owned()],
    )
}

async fn post(app: &Router, host: &str, method: &str, params: Value) -> (StatusCode, Value) {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let request = Request::post("/mcp")
        .header("host", host)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18")
        .header(CALLER_HEADER, "actor/team-a/agent-1")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn call(app: &Router, tool: &str, arguments: Value) -> Value {
    let params = json!({"name": tool, "arguments": arguments});
    let (status, body) = post(app, HOST, "tools/call", params).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

fn text(result: &Value) -> &str {
    result["result"]["content"][0]["text"].as_str().unwrap()
}

#[tokio::test]
async fn offers_one_read_tool_and_one_write_tool() {
    let (status, body) = post(&notebook(), HOST, "tools/list", json!({})).await;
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
    assert_eq!(tools, [("add_note", false), ("list_notes", true)]);
}

#[tokio::test]
async fn a_written_note_is_read_back_by_a_later_request() {
    let app = notebook();
    let added = call(&app, "add_note", json!({"text": "buy milk"})).await;
    assert_eq!(text(&added), "Added note 2.");
    let listed = call(&app, "list_notes", json!({})).await;
    assert_eq!(text(&listed), "1. the first note\n2. buy milk\n");
}

#[tokio::test]
async fn refused_notes_leave_the_notebook_unchanged() {
    let app = notebook();
    for bad in ["  ".to_owned(), "x".repeat(MAX_NOTE_CHARS + 1)] {
        let refused = call(&app, "add_note", json!({"text": bad})).await;
        assert_eq!(refused["error"]["code"], -32602);
    }
    assert_eq!(
        text(&call(&app, "list_notes", json!({})).await),
        "1. the first note\n"
    );

    for _ in 1..MAX_NOTES {
        call(&app, "add_note", json!({"text": "n"})).await;
    }
    let full = call(&app, "add_note", json!({"text": "one too many"})).await;
    assert_eq!(full["error"]["message"], "the notebook is full");
}

#[tokio::test]
async fn an_unknown_host_header_is_refused() {
    let (status, _) = post(&notebook(), "evil.example", "tools/list", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}
