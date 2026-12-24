//! The MCP server, `notify` and `publish` against a small fake of the Kubernetes API (create
//! with 409, get) and of ntfy, over real HTTP.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use approval_gate::cluster::Cluster;
use approval_gate::notify::{self, Ntfy};
use approval_gate::publish::{Published, publish};
use approval_gate::request::Notice;
use approval_gate::server::{CALLER_HEADER, GateServer, app};
use approval_gate::workflow::submission;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::routing::{get, post};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

const HOST: &str = "approval-mcp.test:8080";
const AGENT: &str = "actor/ex-08-approval-gate/session-1";

/// "<plural>/<name>" -> object
type Store = Arc<Mutex<BTreeMap<String, Value>>>;

fn failure(code: u16, reason: &str) -> (StatusCode, String) {
    let status = json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
                        "message": reason, "reason": reason, "code": code});
    (StatusCode::from_u16(code).unwrap(), status.to_string())
}

async fn create(
    State(store): State<Store>,
    Path((namespace, plural)): Path<(String, String)>,
    body: String,
) -> (StatusCode, String) {
    if namespace != "gate" {
        return failure(403, "Forbidden");
    }
    let mut object: Value = serde_json::from_str(&body).unwrap();
    let key = format!("{plural}/{}", object["metadata"]["name"].as_str().unwrap());
    let mut store = store.lock().unwrap();
    if store.contains_key(&key) {
        return failure(409, "AlreadyExists");
    }
    object["metadata"]["uid"] = json!(format!("uid-{}", store.len()));
    store.insert(key, object.clone());
    (StatusCode::CREATED, object.to_string())
}

async fn read(
    State(store): State<Store>,
    Path((_, plural, name)): Path<(String, String, String)>,
) -> (StatusCode, String) {
    match store.lock().unwrap().get(&format!("{plural}/{name}")) {
        Some(object) => (StatusCode::OK, object.to_string()),
        None => failure(404, "NotFound"),
    }
}

async fn listen(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn fake_cluster(namespace: &str) -> (Cluster, Store) {
    let store = Store::default();
    let mut api = Router::new();
    for group in ["/api/v1", "/apis/argoproj.io/v1alpha1"] {
        let objects = format!("{group}/namespaces/{{namespace}}/{{plural}}");
        api = api
            .route(&objects, post(create))
            .route(&format!("{objects}/{{name}}"), get(read));
    }
    let url = listen(api.with_state(store.clone())).await;
    (Cluster::at(&url, namespace).unwrap(), store)
}

async fn rpc(app: &Router, method: &str, params: Value) -> Value {
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let request = Request::post("/mcp")
        .header("host", HOST)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18")
        .header(CALLER_HEADER, AGENT)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn ask(app: &Router, arguments: Value) -> Value {
    let params = json!({"name": "request_notice", "arguments": arguments});
    rpc(app, "tools/call", params).await
}

fn text(answer: &Value) -> &str {
    answer["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{answer}"))
}

fn server(cluster: Cluster) -> Router {
    app(GateServer::new(cluster), vec![HOST.to_owned()])
}

/// What the controller and argo-server write when a person approves in the UI.
fn approve(store: &Store, id: &str) {
    let mut store = store.lock().unwrap();
    let wf = store.get_mut(&format!("workflows/{id}")).unwrap();
    wf["metadata"]["labels"] = json!({
        "workflows.argoproj.io/action": "Resume",
        "workflows.argoproj.io/actor": "0b1c",
        "workflows.argoproj.io/actor-preferred-username": "erin",
    });
    wf["status"] = json!({"phase": "Running", "nodes": {"n1": {
        "type": "Suspend", "templateName": "approval", "phase": "Succeeded",
        "finishedAt": "2026-12-24T10:00:00Z",
        "outputs": {"parameters": [{"name": "approve-or-reject", "value": "approve"}]},
    }}});
}

#[tokio::test]
async fn the_only_tool_submits_the_fixed_template_with_two_parameters() {
    let (cluster, store) = fake_cluster("gate").await;
    let app = server(cluster);
    let tools = rpc(&app, "tools/list", json!({})).await;
    let tools = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "request_notice");
    assert_eq!(tools[0]["inputSchema"]["additionalProperties"], false);

    let answer = ask(&app, json!({"title": "Maintenance", "text": "Tonight"})).await;
    let notice = Notice::new("Maintenance", "Tonight").unwrap();
    let expected = format!("Submitted. Request {} is waiting", notice.id());
    assert!(text(&answer).starts_with(&expected), "{answer}");

    let store = store.lock().unwrap();
    let mut stored = store[&format!("workflows/{}", notice.id())].clone();
    stored["metadata"].as_object_mut().unwrap().remove("uid");
    assert_eq!(stored, submission(&notice, AGENT));
    assert_eq!(store.len(), 1);
}

#[tokio::test]
async fn extra_fields_and_bad_values_submit_nothing() {
    let (cluster, store) = fake_cluster("gate").await;
    let app = server(cluster);
    for arguments in [
        json!({"title": "a", "text": "b", "template": "other"}),
        json!({"title": "a", "text": "b", "decision": "approve"}),
        json!({"title": "a", "text": "b", "serviceAccountName": "admin"}),
        json!({"title": "a"}),
        json!({"title": "a", "text": ["b"]}),
        json!({"title": "a", "text": "{{workflow.uid}}"}),
    ] {
        let answer = ask(&app, arguments.clone()).await;
        let refused = answer["error"]["code"] == -32602 || answer["result"]["isError"] == true;
        assert!(refused, "{arguments}: {answer}");
    }
    assert!(store.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_same_request_many_times_at_once_is_one_workflow() {
    let (cluster, store) = fake_cluster("gate").await;
    let app = server(cluster);
    let calls: Vec<_> = (0..10)
        .map(|_| {
            let app = app.clone();
            tokio::spawn(async move { ask(&app, json!({"title": "a", "text": "b"})).await })
        })
        .collect();
    let mut submitted = 0;
    for call in calls {
        submitted += usize::from(text(&call.await.unwrap()).starts_with("Submitted."));
    }
    assert_eq!((submitted, store.lock().unwrap().len()), (1, 1));
}

#[tokio::test]
async fn a_failed_submit_says_so_without_details() {
    let (cluster, _) = fake_cluster("forbidden").await;
    let answer = ask(&server(cluster), json!({"title": "a", "text": "b"})).await;
    assert_eq!(
        answer["error"]["message"],
        "the request could not be submitted; nothing was started"
    );
}

#[tokio::test]
async fn publish_acts_only_after_an_approval_and_only_once() {
    let (cluster, store) = fake_cluster("gate").await;
    let app = server(cluster.clone());
    ask(&app, json!({"title": "a", "text": "b"})).await;
    let id = Notice::new("a", "b").unwrap().id();
    let notice = format!("configmaps/{id}");

    assert!(publish(&cluster, &id).await.is_err());
    assert!(!store.lock().unwrap().contains_key(&notice));

    approve(&store, &id);
    assert_eq!(publish(&cluster, &id).await.unwrap(), Published::Now);
    let first = store.lock().unwrap()[&notice].clone();
    assert_eq!(first["data"]["approved-by"], "erin");
    assert_eq!(first["data"]["requested-by"], AGENT);

    // The workflow expired, and the same request was approved again.
    store.lock().unwrap().remove(&format!("workflows/{id}"));
    ask(&app, json!({"title": "a", "text": "b"})).await;
    approve(&store, &id);
    assert_eq!(publish(&cluster, &id).await.unwrap(), Published::Before);
    assert_eq!(store.lock().unwrap()[&notice], first);
}

type Received = Arc<Mutex<Option<(HeaderMap, String)>>>;

async fn receive(State(received): State<Received>, headers: HeaderMap, body: String) {
    *received.lock().unwrap() = Some((headers, body));
}

#[tokio::test]
async fn the_notification_has_a_link_and_no_secret_and_no_action() {
    let received = Received::default();
    let ntfy_app = Router::new()
        .route("/approvals", post(receive))
        .with_state(received.clone());
    let url = listen(ntfy_app).await;
    let mut ntfy = Ntfy {
        topic_url: format!("{url}/approvals"),
        user: "publisher".into(),
        password: "s3cret".into(),
    };
    let message = notify::message("https://argo.test/base/", "gate", "notice-1", "30 minutes");
    notify::send(&ntfy, &message).await.unwrap();

    let (headers, body) = received.lock().unwrap().take().unwrap();
    let link = "https://argo.test/base/workflows/gate/notice-1";
    assert_eq!(headers["click"], link);
    assert!(body.contains(link) && !body.contains("s3cret"));
    assert!(headers.contains_key("authorization"));
    assert!(!headers.contains_key("actions") && !headers.contains_key("x-actions"));

    ntfy.topic_url = format!("{url}/missing");
    assert!(notify::send(&ntfy, &message).await.is_err());
}
