//! The server over HTTP, as kgateway calls it: stateless JSON-RPC posts with the
//! public hostname and the verified user in two headers.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use edge_mcp::{CALLER_NAME, CALLER_SUB, EdgeServer, app};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

const HOST: (&str, &str) = ("host", "edge.test");
const ALICE: [(&str, &str); 2] = [(CALLER_SUB, "id-a"), (CALLER_NAME, "alice")];

fn server() -> Router {
    app(EdgeServer::new("the notice"), vec![HOST.1.to_owned()])
}

async fn post(headers: &[(&str, &str)], method: &str, params: Value) -> (StatusCode, Value) {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let mut request = Request::post("/mcp")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body.to_string())).unwrap();
    let response = server().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, answer)
}

async fn call(user: &[(&str, &str)], tool: &str) -> Value {
    let headers = [&[HOST], user].concat();
    let (status, body) = post(&headers, "tools/call", json!({"name": tool})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

#[tokio::test]
async fn every_tool_is_read_only() {
    let headers = [&[HOST], &ALICE[..]].concat();
    let (_, body) = post(&headers, "tools/list", json!({})).await;
    let mut tools: Vec<_> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            (
                t["name"].as_str(),
                t["annotations"]["readOnlyHint"].as_bool(),
            )
        })
        .collect();
    tools.sort();
    assert_eq!(
        tools,
        [
            (Some("read_notice"), Some(true)),
            (Some("whoami"), Some(true))
        ]
    );
}

#[tokio::test]
async fn a_verified_user_gets_answers() {
    let who = call(&ALICE, "whoami").await;
    assert_eq!(
        who["result"]["content"][0]["text"],
        "You are alice (subject id-a)."
    );
    let notice = call(&ALICE, "read_notice").await;
    assert_eq!(notice["result"]["content"][0]["text"], "the notice");
}

#[tokio::test]
async fn a_call_without_a_complete_verified_user_is_refused() {
    let empty_sub = [(CALLER_SUB, ""), ALICE[1]];
    for user in [&[], &ALICE[..1], &ALICE[1..], &empty_sub] {
        for tool in ["whoami", "read_notice"] {
            let refused = call(user, tool).await;
            assert_eq!(refused["error"]["message"], "no verified user", "{tool}");
        }
    }
}

#[tokio::test]
async fn another_host_and_every_browser_origin_are_refused() {
    let evil_host = [&[("host", "evil.example")], &ALICE[..]].concat();
    let evil_origin = [&[HOST, ("origin", "https://evil.example")], &ALICE[..]].concat();
    let own_origin = [&[HOST, ("origin", "https://edge.test")], &ALICE[..]].concat();
    for headers in [evil_host, evil_origin, own_origin] {
        let (status, _) = post(&headers, "tools/list", json!({})).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{headers:?}");
    }
}
