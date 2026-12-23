//! The Cluster area's read API (K.2): `GET /api/...`, every route behind
//! [`Viewer`]. Each handler combines three sources: Kafka (metadata, configs,
//! watermarks, records, groups), Prometheus (replica sizes, rates, the KRaft
//! quorum, lag history) and the Strimzi custom resources (GitOps ownership, the
//! cluster's version, ACLs).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use ex11_common::topics::{PREFIX, is_own_group};
use futures_util::Stream;
use serde::Serialize;
use serde_json::{Value, json};

use crate::audit::Auditor;
use crate::auth::{self, AuthError, TokenVerifier, User};
use crate::browse::{self, Browse, BrowseError, BrowseQuery, Filter, TailLimits, TailQuery};
use crate::kafka::{self, ConfigValue, Kafka, PartitionMeta};
use crate::kube::{self, Kube};
use crate::prom::{self, Prometheus, Sample};
use ex11_common::groups::{GroupDescription, Member};

pub struct AppState {
    pub verifier: TokenVerifier,
    pub kafka: Kafka,
    pub prom: Prometheus,
    pub kube: Kube,
    /// Namespace and name of the Strimzi `Kafka` CR (labels on its metrics).
    pub kafka_namespace: String,
    pub kafka_cluster: String,
    /// Live tails per user (★ 3).
    pub tails: Arc<TailLimits>,
    /// Set on SIGTERM: open tails end, so the graceful shutdown doesn't wait for them.
    pub shutting_down: Arc<AtomicBool>,
    /// The audit trail and the BFF's producer (K.3a).
    pub auditor: Auditor,
    /// The cap on all scratch topics together, in bytes per broker (DESIGN §3.2).
    pub scratch_budget: i64,
    /// The Lab area's view of the control plane (K.3b).
    pub lab: Arc<crate::lab::Lab>,
    /// The S3 lake and market-auditor (K.4a).
    pub lake: crate::lake::Lake,
    /// The Spark bars stream and the Iceberg view (K.5a).
    pub spark: crate::spark::Spark,
    /// The reconcile runs' reports read so far (K.5b).
    pub reports: crate::reconcile::Reports,
    /// The ClickHouse tables (K.7a); `None` without the platform's ClickHouse tier.
    pub clickhouse: Option<crate::clickhouse::ClickHouse>,
}

pub type Shared = Arc<AppState>;

// ---------------------------------------------------------------- errors

pub enum ApiError {
    Auth(AuthError),
    BadRequest(String),
    /// Refused by the console's policy (not a scratch topic, a GitOps topic, the scratch budget): 403.
    Forbidden(String),
    NotFound(String),
    /// The resource's state forbids it (a group with members, a topic that exists): 409.
    Conflict(String),
    TooMany(String),
    /// Not ready yet (the Lab area before the control topic is read): 503.
    Unavailable(String),
    Upstream(anyhow::Error),
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::Upstream(e)
    }
}

impl ApiError {
    fn status_and_message(&self) -> (StatusCode, String) {
        match self {
            ApiError::Auth(AuthError::Unauthenticated(m)) => (StatusCode::UNAUTHORIZED, m.clone()),
            ApiError::Auth(AuthError::Forbidden(m)) | ApiError::Forbidden(m) => {
                (StatusCode::FORBIDDEN, m.clone())
            }
            ApiError::BadRequest(m) => (StatusCode::BAD_REQUEST, m.clone()),
            ApiError::NotFound(m) => (StatusCode::NOT_FOUND, m.clone()),
            ApiError::Conflict(m) => (StatusCode::CONFLICT, m.clone()),
            ApiError::TooMany(m) => (StatusCode::TOO_MANY_REQUESTS, m.clone()),
            ApiError::Unavailable(m) => (StatusCode::SERVICE_UNAVAILABLE, m.clone()),
            ApiError::Upstream(e) => (StatusCode::BAD_GATEWAY, format!("{e:#}")),
        }
    }

    pub fn message(&self) -> String {
        self.status_and_message().1
    }

    /// A refusal by role or console policy (audit result `denied`), not a failure.
    pub fn is_denial(&self) -> bool {
        matches!(
            self,
            ApiError::Auth(AuthError::Forbidden(_))
                | ApiError::Forbidden(_)
                | ApiError::Conflict(_)
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, msg) = self.status_and_message();
        if let ApiError::Upstream(_) = self {
            tracing::warn!(error = msg, "request failed");
        }
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

// ---------------------------------------------------------------- auth

/// A verified user with `kafka-viewer` or `kafka-admin` (DESIGN §4.2).
pub struct Viewer(pub User);

impl FromRequestParts<Shared> for Viewer {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Shared,
    ) -> Result<Self, Self::Rejection> {
        let token = auth::token_from(&parts.headers)
            .ok_or_else(|| ApiError::Auth(AuthError::Unauthenticated("no access token".into())))?;
        let user = state.verifier.verify(token).await.map_err(ApiError::Auth)?;
        let user = auth::require_viewer(user).map_err(ApiError::Auth)?;
        Ok(Viewer(user))
    }
}

#[derive(Serialize)]
pub struct Me {
    #[serde(flatten)]
    user: User,
    /// The example runs with the platform's ClickHouse tier (K.7a).
    clickhouse: bool,
}

pub async fn me(Viewer(user): Viewer, State(s): State<Shared>) -> Json<Me> {
    Json(Me {
        user,
        clickhouse: s.clickhouse.is_some(),
    })
}

// ---------------------------------------------------------------- cluster

#[derive(Serialize)]
pub struct BrokerView {
    id: i32,
    host: String,
    port: i32,
    controller: bool,
    /// From Prometheus (null without metrics).
    leaders: Option<f64>,
    partitions: Option<f64>,
    under_replicated: Option<f64>,
}

#[derive(Serialize)]
pub struct QuorumNode {
    node: i32,
    state: Option<String>,
    leader: Option<f64>,
    epoch: Option<f64>,
    high_watermark: Option<f64>,
    log_end_offset: Option<f64>,
}

#[derive(Serialize)]
pub struct ClusterView {
    cluster_id: Option<String>,
    /// MetadataResponse's controller id. Under KRaft it is a random live broker:
    /// brokers forward admin requests to the active controller.
    controller_id: Option<i32>,
    /// The active controller: the KRaft quorum leader (Prometheus, P8).
    active_controller: Option<i32>,
    kafka: Option<Value>,
    node_pools: Vec<Value>,
    brokers: Vec<BrokerView>,
    quorum: Vec<QuorumNode>,
    metrics: bool,
    topics: usize,
}

pub async fn cluster(_: Viewer, State(s): State<Shared>) -> ApiResult<ClusterView> {
    Ok(Json(cluster_view(&s).await?))
}

/// The cluster as the Cluster page shows it (the Lab's broker panel too, K.4b).
pub async fn cluster_view(s: &AppState) -> Result<ClusterView, ApiError> {
    let md = s.kafka.cluster().await?;
    let sel = s.metric_selector("");
    let (leaders, partitions, urp) = tokio::join!(
        s.prom
            .query_or_empty(format!("kafka_server_replicamanager_leadercount{{{sel}}}")),
        s.prom.query_or_empty(format!(
            "kafka_server_replicamanager_partitioncount{{{sel}}}"
        )),
        s.prom.query_or_empty(format!(
            "kafka_server_replicamanager_underreplicatedpartitions{{{sel}}}"
        )),
    );
    let (leaders, partitions, urp) = (by_broker(&leaders), by_broker(&partitions), by_broker(&urp));
    let quorum = s.quorum().await;
    let active_controller = quorum
        .iter()
        .find(|q| q.state.as_deref() == Some("leader"))
        .map(|q| q.node);
    let brokers = md
        .brokers
        .iter()
        .map(|b| BrokerView {
            id: b.id,
            host: b.host.clone(),
            port: b.port,
            controller: active_controller == Some(b.id),
            leaders: leaders.get(&b.id).copied(),
            partitions: partitions.get(&b.id).copied(),
            under_replicated: urp.get(&b.id).copied(),
        })
        .collect();
    let ns = &s.kafka_namespace;
    let kafka_cr = s
        .kube
        .get(&format!("/apis/kafka.strimzi.io/v1/namespaces/{ns}/kafkas/{}", s.kafka_cluster))
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(error = format!("{e:#}"), "reading the Kafka CR");
            None
        })
        .map(|cr| {
            json!({
                "name": cr.pointer("/metadata/name"),
                "version": cr.pointer("/status/kafkaVersion"),
                "metadata_version": cr.pointer("/status/kafkaMetadataVersion"),
                "operator_last_successful_version": cr.pointer("/status/operatorLastSuccessfulVersion"),
                "conditions": cr.pointer("/status/conditions"),
                "listeners": cr.pointer("/status/listeners"),
            })
        });
    let node_pools = s
        .kube
        .list(&format!(
            "/apis/kafka.strimzi.io/v1/namespaces/{ns}/kafkanodepools?labelSelector=strimzi.io/cluster%3D{}",
            s.kafka_cluster
        ))
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|p| {
            json!({
                "name": p.pointer("/metadata/name"),
                "roles": p.pointer("/spec/roles"),
                "replicas": p.pointer("/spec/replicas"),
                "node_ids": p.pointer("/status/nodeIds"),
            })
        })
        .collect();
    Ok(ClusterView {
        cluster_id: md.cluster_id,
        controller_id: md.controller_id,
        active_controller,
        kafka: kafka_cr,
        node_pools,
        brokers,
        quorum,
        metrics: s.prom.enabled(),
        topics: md.topics.len(),
    })
}

pub async fn broker(_: Viewer, State(s): State<Shared>, Path(id): Path<i32>) -> ApiResult<Value> {
    let md = s.kafka.cluster().await?;
    let b = md
        .brokers
        .iter()
        .find(|b| b.id == id)
        .ok_or_else(|| ApiError::NotFound(format!("broker {id}")))?;
    let configs = s.kafka.broker_configs(id).await?;
    Ok(Json(
        json!({ "broker": b, "controller": md.controller_id == Some(id), "configs": configs }),
    ))
}

// ---------------------------------------------------------------- topics

#[derive(Serialize)]
pub struct TopicSummary {
    name: String,
    partitions: usize,
    replication_factor: usize,
    under_replicated: usize,
    offline: usize,
    cleanup_policy: Option<String>,
    retention_ms: Option<String>,
    retention_bytes: Option<String>,
    min_insync_replicas: Option<String>,
    /// Sum over partitions of the largest replica (Prometheus).
    size_bytes: Option<f64>,
    /// Sum over partitions of high − low watermark.
    records: i64,
    /// The owning `KafkaTopic` CR (namespace/name) when GitOps manages the topic.
    gitops: Option<Value>,
}

pub async fn topics(_: Viewer, State(s): State<Shared>) -> ApiResult<Vec<TopicSummary>> {
    let md = s.kafka.cluster().await?;
    let names: Vec<String> = md.topics.iter().map(|t| t.name.clone()).collect();
    let sel = s.metric_selector(r#",topic=~"ex11_.*""#);
    let (configs, crs, sizes) = tokio::join!(
        s.kafka.topic_configs(&names),
        s.kafka_topic_crs(),
        s.prom.query_or_empty(format!(
            "sum by (topic) (max by (topic, partition) (kafka_log_log_size{{{sel}}}))"
        )),
    );
    let configs: HashMap<String, Vec<ConfigValue>> = configs?.into_iter().collect();
    // Keyed by the sanitized label (prom::topic_label).
    let sizes: HashMap<&str, f64> = sizes.iter().map(|x| (x.label("topic"), x.value)).collect();
    let mut out = Vec::new();
    for t in &md.topics {
        let marks = s
            .kafka
            .watermarks(&t.name, t.partitions.iter().map(|p| p.id).collect())
            .await?;
        let empty = vec![];
        let c = configs.get(&t.name).unwrap_or(&empty);
        let get = |k: &str| kafka::config(c, k).map(str::to_owned);
        out.push(TopicSummary {
            name: t.name.clone(),
            partitions: t.partitions.len(),
            replication_factor: t.partitions.first().map_or(0, |p| p.replicas.len()),
            under_replicated: t.partitions.iter().filter(|p| under_replicated(p)).count(),
            offline: t.partitions.iter().filter(|p| p.leader < 0).count(),
            cleanup_policy: get("cleanup.policy"),
            retention_ms: get("retention.ms"),
            retention_bytes: get("retention.bytes"),
            min_insync_replicas: get("min.insync.replicas"),
            size_bytes: sizes.get(prom::topic_label(&t.name).as_str()).copied(),
            records: marks.iter().map(|(_, lo, hi)| (hi - lo).max(0)).sum(),
            gitops: crs.get(&t.name).map(cr_ref),
        });
    }
    Ok(Json(out))
}

#[derive(Serialize)]
pub struct PartitionView {
    id: i32,
    leader: i32,
    replicas: Vec<i32>,
    isr: Vec<i32>,
    under_replicated: bool,
    offline: bool,
    error: Option<String>,
    log_start_offset: i64,
    log_end_offset: i64,
    records: i64,
    size_bytes: Option<f64>,
    /// Records appended per second over the last 2 minutes (Prometheus).
    records_per_sec: Option<f64>,
}

pub async fn topic(
    _: Viewer,
    State(s): State<Shared>,
    Path(name): Path<String>,
) -> ApiResult<Value> {
    let t = s
        .kafka
        .topic(&name)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("topic {name}")))?;
    let partitions = s.partition_views(&name, &t.partitions).await?;
    let (configs, crs, acls) = tokio::join!(
        s.kafka.topic_configs(std::slice::from_ref(&name)),
        s.kafka_topic_crs(),
        s.acl_entries(),
    );
    let configs = configs?
        .into_iter()
        .next()
        .map(|(_, c)| c)
        .unwrap_or_default();
    Ok(Json(json!({
        "name": name,
        "partitions": partitions,
        "configs": configs,
        "gitops": crs.get(&name).map(cr_ref),
        "kafka_topic": crs.get(&name),
        "metrics": s.prom.enabled(),
        "schema": ex11_common::topics::schema_of(&name),
        "acls": acls.into_iter().filter(|a| a.grants("topic", &name)).collect::<Vec<_>>(),
    })))
}

#[derive(Serialize)]
pub struct ReplicaView {
    broker: i32,
    leader: bool,
    in_sync: bool,
    size_bytes: Option<f64>,
    log_end_offset: Option<f64>,
}

pub async fn partition(
    _: Viewer,
    State(s): State<Shared>,
    Path((name, id)): Path<(String, i32)>,
) -> ApiResult<Value> {
    let t = s
        .kafka
        .topic(&name)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("topic {name}")))?;
    let p = t
        .partitions
        .iter()
        .find(|p| p.id == id)
        .cloned()
        .ok_or_else(|| ApiError::NotFound(format!("partition {name}/{id}")))?;
    let view = s
        .partition_views(&name, std::slice::from_ref(&p))
        .await?
        .pop()
        .ok_or_else(|| ApiError::NotFound(format!("partition {name}/{id}")))?;
    let sel = s.metric_selector(&format!(
        ",topic={},partition={}",
        prom::quote(&prom::topic_label(&name)),
        prom::quote(&id.to_string())
    ));
    let (sizes, leos) = tokio::join!(
        s.prom
            .query_or_empty(format!("kafka_log_log_size{{{sel}}}")),
        s.prom
            .query_or_empty(format!("kafka_log_log_logendoffset{{{sel}}}")),
    );
    let (sizes, leos) = (by_broker(&sizes), by_broker(&leos));
    let replicas: Vec<ReplicaView> = p
        .replicas
        .iter()
        .map(|&b| ReplicaView {
            broker: b,
            leader: b == p.leader,
            in_sync: p.isr.contains(&b),
            size_bytes: sizes.get(&b).copied(),
            log_end_offset: leos.get(&b).copied(),
        })
        .collect();
    Ok(Json(
        json!({ "topic": name, "partition": view, "replicas": replicas, "metrics": s.prom.enabled() }),
    ))
}

// ---------------------------------------------------------------- messages (K.2b)

/// An `ex11.*` topic and its partition count, else 404.
pub(crate) async fn ex11_topic(s: &AppState, name: &str) -> Result<i32, ApiError> {
    let not_found = || ApiError::NotFound(format!("topic {name}"));
    if !name.starts_with(PREFIX) {
        return Err(not_found());
    }
    let t = s.kafka.topic(name).await?.ok_or_else(not_found)?;
    Ok(i32::try_from(t.partitions.len()).unwrap_or(i32::MAX))
}

/// `GET /api/topics/{name}/messages`: by partition + offset, by timestamp, by
/// key (its murmur2 partition), newest first by default; an optional bounded
/// content filter. See [`BrowseQuery`].
pub async fn messages(
    _: Viewer,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Query(q): Query<BrowseQuery>,
) -> ApiResult<Browse> {
    let n = ex11_topic(&s, &name).await?;
    let env = s.kafka.env.clone();
    let res = tokio::task::spawn_blocking(move || browse::browse(&env, &name, n, &q))
        .await
        .map_err(|e| ApiError::Upstream(e.into()))?;
    match res {
        Ok(b) => Ok(Json(b)),
        Err(BrowseError::BadRequest(m)) => Err(ApiError::BadRequest(m)),
        Err(BrowseError::Upstream(e)) => Err(ApiError::Upstream(e)),
    }
}

/// How often a tail sends what it buffered.
const TAIL_FLUSH: Duration = Duration::from_millis(500);

/// `GET /api/tail/{name}`: Server-Sent Events. `start` (partitions and
/// start offsets), then `records` batches (`dropped` counts what the bounded
/// buffer discarded), then `end` or `error`. The reader `assign`s partitions
/// without a group, so a tail never moves anyone's offsets.
pub async fn tail(
    Viewer(user): Viewer,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Query(q): Query<TailQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let n = ex11_topic(&s, &name).await?;
    let partitions = match q.partition {
        Some(p) if !(0..n).contains(&p) => {
            return Err(ApiError::BadRequest(format!(
                "partition {p} does not exist (0..{n})"
            )));
        }
        Some(p) => vec![p],
        None => (0..n).collect(),
    };
    let back = q.back.unwrap_or(0);
    if !(0..=browse::TAIL_MAX_BACK).contains(&back) {
        return Err(ApiError::BadRequest(format!(
            "back must be 0..={}",
            browse::TAIL_MAX_BACK
        )));
    }
    let seconds = q.seconds.unwrap_or(browse::TAIL_MAX_SECONDS);
    if !(1..=browse::TAIL_MAX_SECONDS).contains(&seconds) {
        return Err(ApiError::BadRequest(format!(
            "seconds must be 1..={}",
            browse::TAIL_MAX_SECONDS
        )));
    }
    let read_committed =
        browse::read_committed(q.isolation.as_deref()).map_err(ApiError::BadRequest)?;
    let guard = s.tails.acquire(&user.sub).ok_or_else(|| {
        ApiError::TooMany(format!(
            "at most {} live tails per user: close one first",
            s.tails.max()
        ))
    })?;
    browse::spawn_tail(
        s.kafka.env.clone(),
        name.clone(),
        partitions,
        back,
        Filter::parse(q.filter.as_deref()),
        read_committed,
        guard.shared.clone(),
    );
    tracing::info!(user = user.username, topic = name, seconds, "tail opened");

    struct Tail {
        guard: browse::TailGuard,
        state: Shared,
        topic: String,
        started: bool,
        done: bool,
        opened: Instant,
        deadline: Instant,
        tick: tokio::time::Interval,
    }
    let init = Tail {
        guard,
        state: s,
        topic: name,
        started: false,
        done: false,
        opened: Instant::now(),
        deadline: Instant::now() + Duration::from_secs(seconds),
        tick: tokio::time::interval(TAIL_FLUSH),
    };
    let stream = futures_util::stream::unfold(init, |mut t| async move {
        if t.done {
            return None;
        }
        loop {
            t.tick.tick().await;
            let shared = &t.guard.shared;
            if !t.started {
                let started = shared.started.lock().unwrap().clone();
                match started {
                    Some(Ok(starts)) => {
                        t.started = true;
                        let data = json!({
                            "topic": t.topic,
                            "partitions": starts.iter().map(|(p, o)| json!({"partition": p, "start": o})).collect::<Vec<_>>(),
                            "buffer": browse::TAIL_BUFFER,
                            "seconds": t.deadline.saturating_duration_since(t.opened).as_secs(),
                        });
                        return Some((Ok(sse("start", &data)), t));
                    }
                    Some(Err(e)) => {
                        t.done = true;
                        return Some((Ok(sse("error", &json!({ "error": e }))), t));
                    }
                    None if t.opened.elapsed() > Duration::from_secs(30) => {
                        t.done = true;
                        let data =
                            json!({ "error": "the tail's consumer did not start within 30 s" });
                        return Some((Ok(sse("error", &data)), t));
                    }
                    None => continue,
                }
            }
            // The deadline first: a busy topic has records at every flush.
            let reason = if t.state.shutting_down.load(Ordering::Relaxed) {
                Some("the console is restarting")
            } else if Instant::now() >= t.deadline {
                Some("time limit reached")
            } else {
                None
            };
            if let Some(reason) = reason {
                t.done = true;
                let data = json!({
                    "reason": reason,
                    "received": shared.received.load(Ordering::Relaxed),
                    "dropped": shared.dropped.load(Ordering::Relaxed),
                });
                return Some((Ok(sse("end", &data)), t));
            }
            let records = shared.drain();
            if !records.is_empty() {
                let data = json!({
                    "records": records,
                    "received": shared.received.load(Ordering::Relaxed),
                    "dropped": shared.dropped.load(Ordering::Relaxed),
                });
                return Some((Ok(sse("records", &data)), t));
            }
        }
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

fn sse(event: &str, data: &Value) -> Event {
    Event::default().event(event).data(data.to_string())
}

// ---------------------------------------------------------------- consumer groups (K.2b)

#[derive(Serialize)]
pub struct GroupSummary {
    id: String,
    state: String,
    protocol: String,
    simple: bool,
    members: usize,
    assignor: String,
    coordinator: Option<i32>,
    /// Topics in the members' assignments.
    topics: Vec<String>,
    /// Total lag, from Kafka Exporter (refreshed at the scrape interval).
    lag: Option<f64>,
    error: Option<String>,
}

pub async fn groups(_: Viewer, State(s): State<Shared>) -> ApiResult<Vec<GroupSummary>> {
    let listing = s.kafka.list_groups().await?;
    let ids: Vec<String> = listing.iter().map(|g| g.id.clone()).collect();
    let sel = s.metric_selector(r#",consumergroup=~"ex11\\..*""#);
    let (descs, lag) = tokio::join!(
        s.kafka.describe_groups(ids),
        s.prom.query_or_empty(format!(
            "sum by (consumergroup) (kafka_consumergroup_lag{{{sel}}})"
        )),
    );
    let descs: HashMap<String, GroupDescription> =
        descs?.into_iter().map(|d| (d.id.clone(), d)).collect();
    let lag: HashMap<&str, f64> = lag
        .iter()
        .map(|x| (x.label("consumergroup"), x.value))
        .collect();
    Ok(Json(
        listing
            .into_iter()
            .map(|g| {
                let d = descs.get(&g.id);
                let topics: BTreeSet<String> = d
                    .iter()
                    .flat_map(|d| &d.members)
                    .flat_map(|m| &m.assignment)
                    .map(|tp| tp.topic.clone())
                    .collect();
                GroupSummary {
                    lag: lag.get(g.id.as_str()).copied(),
                    state: d.map_or(g.state.clone(), |d| d.state.clone()),
                    protocol: g.protocol.clone(),
                    simple: g.simple,
                    members: d.map_or(0, |d| d.members.len()),
                    assignor: d.map(|d| d.assignor.clone()).unwrap_or_default(),
                    coordinator: d.and_then(|d| d.coordinator),
                    topics: topics.into_iter().collect(),
                    error: d.and_then(|d| d.error.clone()),
                    id: g.id,
                }
            })
            .collect(),
    ))
}

#[derive(Serialize)]
pub struct GroupPartition {
    topic: String,
    partition: i32,
    /// None: assigned, but nothing committed yet.
    committed: Option<i64>,
    log_end: Option<i64>,
    /// log end − committed.
    lag: Option<i64>,
    /// The member the partition is assigned to (none while the group is empty).
    member_id: Option<String>,
    client_id: Option<String>,
    host: Option<String>,
}

const LAG_WINDOW: Duration = Duration::from_secs(30 * 60);
const LAG_STEP: Duration = Duration::from_secs(30);

pub async fn group(_: Viewer, State(s): State<Shared>, Path(id): Path<String>) -> ApiResult<Value> {
    let not_found = || ApiError::NotFound(format!("group {id}"));
    if !is_own_group(&id) {
        return Err(not_found());
    }
    let (desc, committed, acls) = tokio::join!(
        s.kafka.describe_groups(vec![id.clone()]),
        s.kafka.committed(&id),
        s.acl_entries(),
    );
    let desc = desc?.into_iter().next().ok_or_else(not_found)?;
    let committed = committed?;
    let missing = desc.error.is_some() || desc.state.eq_ignore_ascii_case("dead");
    if missing && committed.is_empty() {
        return Err(not_found());
    }
    // Assigned or committed partitions, with their owner.
    let mut owner: BTreeMap<(String, i32), &Member> = BTreeMap::new();
    for m in &desc.members {
        for tp in &m.assignment {
            owner.insert((tp.topic.clone(), tp.partition), m);
        }
    }
    let mut keys: BTreeSet<(String, i32)> = owner.keys().cloned().collect();
    let commits: HashMap<(String, i32), i64> = committed
        .iter()
        .map(|c| ((c.topic.clone(), c.partition), c.offset))
        .collect();
    keys.extend(commits.keys().cloned());
    let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
    for (t, p) in &keys {
        by_topic.entry(t.clone()).or_default().push(*p);
    }
    let mut ends: HashMap<(String, i32), i64> = HashMap::new();
    for (t, parts) in by_topic {
        if !t.starts_with(PREFIX) {
            continue;
        }
        match s.kafka.watermarks(&t, parts).await {
            Ok(marks) => ends.extend(marks.into_iter().map(|(p, _, hi)| ((t.clone(), p), hi))),
            Err(e) => tracing::warn!(topic = t, error = format!("{e:#}"), "group watermarks"),
        }
    }
    let partitions: Vec<GroupPartition> = keys
        .into_iter()
        .map(|k| {
            let committed = commits.get(&k).copied().filter(|o| *o >= 0);
            let log_end = ends.get(&k).copied();
            let m = owner.get(&k);
            GroupPartition {
                lag: committed.zip(log_end).map(|(c, e)| (e - c).max(0)),
                member_id: m.map(|m| m.member_id.clone()),
                client_id: m.map(|m| m.client_id.clone()),
                host: m.map(|m| m.host.clone()),
                topic: k.0,
                partition: k.1,
                committed,
                log_end,
            }
        })
        .collect();
    let total_lag: i64 = partitions.iter().filter_map(|p| p.lag).sum();

    let sel = s.metric_selector(&format!(",consumergroup={}", prom::quote(&id)));
    let total_q = format!("sum(kafka_consumergroup_lag{{{sel}}})");
    let partition_q = format!("sum by (topic, partition) (kafka_consumergroup_lag{{{sel}}})");
    let (total, per_partition) = tokio::join!(
        s.prom.query_range(&total_q, LAG_WINDOW, LAG_STEP),
        s.prom.query_range(&partition_q, LAG_WINDOW, LAG_STEP),
    );
    let total = total.unwrap_or_else(|e| {
        tracing::warn!(error = format!("{e:#}"), "lag history");
        vec![]
    });
    let per_partition = per_partition.unwrap_or_default();
    Ok(Json(json!({
        "group": desc,
        "partitions": partitions,
        "total_lag": total_lag,
        "history": {
            "window_seconds": LAG_WINDOW.as_secs(),
            "step_seconds": LAG_STEP.as_secs(),
            "total": total.first().map(|s| s.points.clone()).unwrap_or_default(),
            "partitions": per_partition.iter().map(|x| json!({
                "topic": x.label("topic"),
                "partition": x.label("partition").parse::<i32>().ok(),
                "points": x.points,
            })).collect::<Vec<_>>(),
        },
        "metrics": s.prom.enabled(),
        "acls": acls.into_iter().filter(|a| a.grants("group", &id)).collect::<Vec<_>>(),
    })))
}

// ---------------------------------------------------------------- schemas, ACLs (K.2b)

/// `GET /api/schemas/{name}`: a JSON Schema from Git, as compiled into the
/// components (the same text they validate with).
pub async fn schema(_: Viewer, Path(name): Path<String>) -> ApiResult<Value> {
    let s = ex11_common::schemas::SCHEMAS
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| ApiError::NotFound(format!("schema {name}")))?;
    let source: Value = serde_json::from_str(s.source)
        .map_err(|e| ApiError::Upstream(anyhow::anyhow!("{name}.json: {e}")))?;
    Ok(Json(json!({
        "name": s.name,
        "url": format!("{}/{}.json", ex11_common::cloudevents::SCHEMA_BASE, s.name),
        "schema": source,
    })))
}

/// One ACL rule of a `KafkaUser` (Strimzi `simple` authorization).
#[derive(Debug, Clone, Serialize)]
pub struct AclEntry {
    user: String,
    resource_type: String,
    name: String,
    /// `literal` or `prefix`.
    pattern: String,
    operations: Vec<String>,
    host: String,
    /// `allow` or `deny`.
    effect: String,
}

impl AclEntry {
    /// Does this rule apply to resource `name` of type `kind` (Kafka's matching)?
    pub fn grants(&self, kind: &str, name: &str) -> bool {
        self.resource_type == kind
            && match self.pattern.as_str() {
                "prefix" => name.starts_with(&self.name),
                _ => self.name == name || self.name == "*",
            }
    }

    /// Rules on `ex11.*` resources (or wildcards that cover them) and cluster rules.
    fn about_ex11(&self) -> bool {
        self.resource_type == "cluster"
            || self.name.starts_with(PREFIX)
            || (self.pattern == "literal" && self.name == "*")
            || (self.pattern == "prefix" && PREFIX.starts_with(&self.name))
    }
}

fn acl_entries_of(cr: &Value) -> Vec<AclEntry> {
    let user = cr
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let text = |v: &Value, p: &str, default: &str| {
        v.pointer(p)
            .and_then(Value::as_str)
            .unwrap_or(default)
            .to_owned()
    };
    cr.pointer("/spec/authorization/acls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|a| {
            let mut operations: Vec<String> = a
                .get("operations")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            if let Some(op) = a.get("operation").and_then(Value::as_str) {
                operations.push(op.to_owned());
            }
            AclEntry {
                user: user.to_owned(),
                resource_type: text(a, "/resource/type", ""),
                name: text(a, "/resource/name", ""),
                pattern: text(a, "/resource/patternType", "literal"),
                operations,
                host: text(a, "/host", "*"),
                effect: text(a, "/type", "allow"),
            }
        })
        .collect()
}

/// `GET /api/acls`: the users with rules on `ex11.*`, and the cluster's super
/// users (who bypass ACLs).
pub async fn acls(_: Viewer, State(s): State<Shared>) -> ApiResult<Value> {
    let path = format!(
        "/apis/kafka.strimzi.io/v1/namespaces/{}/kafkas/{}",
        s.kafka_namespace, s.kafka_cluster
    );
    let (users, kafka_cr) = tokio::join!(s.kafka_users(), s.kube.get(&path));
    let super_users = kafka_cr
        .unwrap_or_else(|e| {
            tracing::warn!(error = format!("{e:#}"), "reading the Kafka CR");
            None
        })
        .and_then(|cr| cr.pointer("/spec/kafka/authorization/superUsers").cloned())
        .unwrap_or(Value::Array(vec![]));
    let users: Vec<Value> = users
        .iter()
        .filter_map(|cr| {
            let entries: Vec<AclEntry> = acl_entries_of(cr).into_iter().filter(AclEntry::about_ex11).collect();
            entries.iter().any(|e| e.resource_type != "cluster").then(|| {
                json!({
                    "name": cr.pointer("/metadata/name"),
                    // Strimzi client quotas (produce/consume byte rates, request %), read-only.
                    "quotas": cr.pointer("/spec/quotas"),
                    "ready": cr.pointer("/status/conditions").and_then(Value::as_array).is_some_and(|c| {
                        c.iter().any(|c| c.get("type") == Some(&json!("Ready")) && c.get("status") == Some(&json!("True")))
                    }),
                    "acls": entries,
                })
            })
        })
        .collect();
    Ok(Json(json!({ "super_users": super_users, "users": users })))
}

// ---------------------------------------------------------------- helpers

impl AppState {
    /// Label matchers of the Strimzi cluster's metrics, plus `extra` (`,k="v"`).
    pub(crate) fn metric_selector(&self, extra: &str) -> String {
        format!(
            "namespace={},strimzi_io_cluster={}{extra}",
            prom::quote(&self.kafka_namespace),
            prom::quote(&self.kafka_cluster)
        )
    }

    async fn partition_views(
        &self,
        topic: &str,
        parts: &[PartitionMeta],
    ) -> Result<Vec<PartitionView>, ApiError> {
        let marks = self
            .kafka
            .watermarks(topic, parts.iter().map(|p| p.id).collect())
            .await?;
        let marks: HashMap<i32, (i64, i64)> =
            marks.into_iter().map(|(p, lo, hi)| (p, (lo, hi))).collect();
        let sel = self.metric_selector(&format!(
            ",topic={}",
            prom::quote(&prom::topic_label(topic))
        ));
        let (sizes, rates) = tokio::join!(
            self.prom
                .query_or_empty(format!("max by (partition) (kafka_log_log_size{{{sel}}})")),
            self.prom.query_or_empty(format!(
                "max by (partition) (rate(kafka_log_log_logendoffset{{{sel}}}[2m]))"
            )),
        );
        let (sizes, rates) = (by_partition(&sizes), by_partition(&rates));
        Ok(parts
            .iter()
            .map(|p| {
                let (lo, hi) = marks.get(&p.id).copied().unwrap_or((-1, -1));
                PartitionView {
                    id: p.id,
                    leader: p.leader,
                    replicas: p.replicas.clone(),
                    isr: p.isr.clone(),
                    under_replicated: under_replicated(p),
                    offline: p.leader < 0,
                    error: p.error.clone(),
                    log_start_offset: lo,
                    log_end_offset: hi,
                    records: (hi - lo).max(0),
                    size_bytes: sizes.get(&p.id).copied(),
                    records_per_sec: rates.get(&p.id).copied(),
                }
            })
            .collect())
    }

    async fn kafka_users(&self) -> Vec<Value> {
        let path = format!(
            "/apis/kafka.strimzi.io/v1/namespaces/{}/kafkausers?labelSelector=strimzi.io/cluster%3D{}",
            self.kafka_namespace, self.kafka_cluster
        );
        self.kube.list(&path).await.unwrap_or_else(|e| {
            tracing::warn!(error = format!("{e:#}"), "listing KafkaUsers");
            vec![]
        })
    }

    /// Every ACL rule of every `KafkaUser` of the cluster.
    async fn acl_entries(&self) -> Vec<AclEntry> {
        self.kafka_users()
            .await
            .iter()
            .flat_map(acl_entries_of)
            .collect()
    }

    /// `KafkaTopic` CRs of `ex11.*` topics in the cluster's namespace, by topic name.
    pub(crate) async fn kafka_topic_crs(&self) -> BTreeMap<String, Value> {
        let path = format!(
            "/apis/kafka.strimzi.io/v1/namespaces/{}/kafkatopics?labelSelector=strimzi.io/cluster%3D{}",
            self.kafka_namespace, self.kafka_cluster
        );
        match self.kube.list(&path).await {
            Ok(items) => items
                .into_iter()
                .filter_map(|cr| {
                    let name = kube::kafka_topic_name(&cr)?.to_owned();
                    name.starts_with(ex11_common::topics::PREFIX)
                        .then_some((name, cr))
                })
                .collect(),
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "listing KafkaTopics");
                BTreeMap::new()
            }
        }
    }

    /// The KRaft quorum as each node reports it (raft metrics, P8).
    async fn quorum(&self) -> Vec<QuorumNode> {
        let sel = self.metric_selector("");
        let q = |m: &str| format!("kafka_server_raft_metrics_{m}{{{sel}}}");
        let (leader, epoch, hw, leo, state) = tokio::join!(
            self.prom.query_or_empty(q("current_leader")),
            self.prom.query_or_empty(q("current_epoch")),
            self.prom.query_or_empty(q("high_watermark")),
            self.prom.query_or_empty(q("log_end_offset")),
            self.prom.query_or_empty(q("current_state_info")),
        );
        let (leader, epoch, hw, leo) = (
            by_broker(&leader),
            by_broker(&epoch),
            by_broker(&hw),
            by_broker(&leo),
        );
        let states: HashMap<i32, String> = state
            .iter()
            .filter(|x| x.value > 0.0)
            .filter_map(|x| {
                Some((
                    prom::broker_of_pod(x.label("kubernetes_pod_name"))?,
                    x.label("current_state").to_owned(),
                ))
            })
            .collect();
        let mut nodes: Vec<i32> = leader.keys().chain(epoch.keys()).copied().collect();
        nodes.sort();
        nodes.dedup();
        nodes
            .into_iter()
            .map(|n| QuorumNode {
                node: n,
                state: states.get(&n).cloned(),
                leader: leader.get(&n).copied(),
                epoch: epoch.get(&n).copied(),
                high_watermark: hw.get(&n).copied(),
                log_end_offset: leo.get(&n).copied(),
            })
            .collect()
    }
}

fn under_replicated(p: &PartitionMeta) -> bool {
    p.isr.len() < p.replicas.len()
}

fn cr_ref(cr: &Value) -> Value {
    json!({
        "kind": "KafkaTopic",
        "namespace": cr.pointer("/metadata/namespace"),
        "name": cr.pointer("/metadata/name"),
    })
}

fn by_broker(samples: &[Sample]) -> HashMap<i32, f64> {
    samples
        .iter()
        .filter_map(|x| {
            Some((
                prom::broker_of_pod(x.label("kubernetes_pod_name"))?,
                x.value,
            ))
        })
        .collect()
}

fn by_partition(samples: &[Sample]) -> HashMap<i32, f64> {
    samples
        .iter()
        .filter_map(|x| Some((x.label("partition").parse().ok()?, x.value)))
        .collect()
}
