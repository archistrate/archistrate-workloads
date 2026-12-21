//! The Cluster area's read API (K.2): `GET /api/...`, every route behind
//! [`Viewer`]. Each handler combines three sources: Kafka (metadata, configs,
//! watermarks), Prometheus (replica sizes, rates, the KRaft quorum) and the
//! Strimzi custom resources (GitOps ownership, the cluster's version).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::Json;
use axum::extract::{FromRequestParts, Path, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::{Value, json};

use crate::auth::{self, AuthError, TokenVerifier, User};
use crate::kafka::{self, ConfigValue, Kafka, PartitionMeta};
use crate::kube::{self, Kube};
use crate::prom::{self, Prometheus, Sample};

pub struct AppState {
    pub verifier: TokenVerifier,
    pub kafka: Kafka,
    pub prom: Prometheus,
    pub kube: Kube,
    /// Namespace and name of the Strimzi `Kafka` CR (labels on its metrics).
    pub kafka_namespace: String,
    pub kafka_cluster: String,
}

pub type Shared = Arc<AppState>;

// ---------------------------------------------------------------- errors

pub enum ApiError {
    Auth(AuthError),
    NotFound(String),
    Upstream(anyhow::Error),
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::Upstream(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, msg) = match self {
            ApiError::Auth(AuthError::Unauthenticated(m)) => (StatusCode::UNAUTHORIZED, m),
            ApiError::Auth(AuthError::Forbidden(m)) => (StatusCode::FORBIDDEN, m),
            ApiError::NotFound(m) => (StatusCode::NOT_FOUND, m),
            ApiError::Upstream(e) => {
                tracing::warn!(error = format!("{e:#}"), "request failed");
                (StatusCode::BAD_GATEWAY, format!("{e:#}"))
            }
        };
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

pub async fn me(Viewer(user): Viewer) -> Json<User> {
    Json(user)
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
    Ok(Json(ClusterView {
        cluster_id: md.cluster_id,
        controller_id: md.controller_id,
        active_controller,
        kafka: kafka_cr,
        node_pools,
        brokers,
        quorum,
        metrics: s.prom.enabled(),
        topics: md.topics.len(),
    }))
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
    let (configs, crs) = tokio::join!(
        s.kafka.topic_configs(std::slice::from_ref(&name)),
        s.kafka_topic_crs()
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

// ---------------------------------------------------------------- helpers

impl AppState {
    /// Label matchers of the Strimzi cluster's metrics, plus `extra` (`,k="v"`).
    fn metric_selector(&self, extra: &str) -> String {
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

    /// `KafkaTopic` CRs of `ex11.*` topics in the cluster's namespace, by topic name.
    async fn kafka_topic_crs(&self) -> BTreeMap<String, Value> {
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
