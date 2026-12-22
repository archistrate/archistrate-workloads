//! The Cluster area's admin actions (K.3a, DESIGN §5): scratch topics (create,
//! alter configs, add partitions, delete, produce), delete records before an
//! offset on any `ex11.*` topic, and offset resets of an empty group.
//!
//! Three layers refuse what the lab doesn't allow:
//! * the **broker**: the BFF's ACLs grant structural rights (Create, Alter,
//!   AlterConfigs) and Write only on `ex11.scratch.`, so GitOps topics stay
//!   read-only even if this code is wrong;
//! * the **console's policy** here: the scratch caps of DESIGN §3.2 (partitions,
//!   `retention.bytes`, the budget of all scratch topics), no structural change
//!   to a topic a `KafkaTopic` CR owns, an append-only audit topic, resets only
//!   for an empty group;
//! * the **role**: every action needs `kafka-admin`.
//!
//! Each mutation needs the `X-Requested-By: kafka-console` header (CSRF: a
//! cross-site form can't set it, and a cross-site `fetch` that sets it needs a
//! CORS preflight the BFF never grants) and writes exactly one `audit.v1`
//! record: `ok`, `error` or `denied`. Destructive actions take a typed
//! confirmation (`confirm` = the topic or group name), checked here too.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use axum::Json;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use ex11_common::topics::{self, PREFIX, SCRATCH_PREFIX};
use rdkafka::admin::{
    AdminOptions, AlterConfig, NewPartitions, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::consumer::Consumer;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use rdkafka::{Offset, TopicPartitionList};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{self, ApiError, AppState, Shared, Viewer};
use crate::audit::{Action, Outcome};
use crate::auth::{ADMIN_ROLE, AuthError, User};
use crate::{browse, kafka};

const TIMEOUT: Duration = Duration::from_secs(10);

pub const CSRF_HEADER: &str = "x-requested-by";
pub const CSRF_VALUE: &str = "kafka-console";

// ---------------------------------------------------------------- scratch policy (DESIGN §3.2)

const MIB: i64 = 1 << 20;
pub const MAX_PARTITIONS: i32 = 12;
pub const REPLICATION_FACTOR: i32 = 3;
pub const RETENTION_BYTES_DEFAULT: i64 = 8 * MIB;
pub const RETENTION_BYTES_MIN: i64 = MIB;
pub const RETENTION_BYTES_MAX: i64 = 32 * MIB;
pub const SEGMENT_BYTES: i64 = 4 * MIB;
pub const BUDGET_DEFAULT_MIB: i64 = 64;
pub const BUDGET_MAX_MIB: i64 = 256;
/// The configs an admin may set on a scratch topic.
pub const EDITABLE: [&str; 4] = [
    "cleanup.policy",
    "retention.ms",
    "retention.bytes",
    "min.insync.replicas",
];
/// The largest message the console produces.
const MAX_VALUE_BYTES: usize = 64 * 1024;

/// A scratch topic name: the prefix, then lower-case letters, digits, `.`, `_`, `-`.
pub fn check_scratch_name(name: &str) -> Result<(), String> {
    let rest = name.strip_prefix(SCRATCH_PREFIX).ok_or_else(|| {
        format!(
            "{name} is not a scratch topic: console-created topics are named {SCRATCH_PREFIX}<name>"
        )
    })?;
    let ok = !rest.is_empty()
        && name.len() <= 120
        && rest.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && rest
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c));
    if ok {
        Ok(())
    } else {
        Err(format!(
            "{name}: after {SCRATCH_PREFIX}, use 1-{} lower-case letters, digits, '.', '_' or '-', starting with a letter or digit",
            120 - SCRATCH_PREFIX.len()
        ))
    }
}

/// One editable config value, checked and normalised.
pub fn check_config(key: &str, value: &str) -> Result<String, String> {
    let int = |lo: i64, hi: i64| -> Result<i64, String> {
        value
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|v| (lo..=hi).contains(v))
            .ok_or_else(|| format!("{key} must be an integer in {lo}..={hi}, not {value:?}"))
    };
    match key {
        "cleanup.policy" => {
            let mut parts: Vec<&str> = value.split(',').map(str::trim).collect();
            parts.sort_unstable();
            parts.dedup();
            match parts.as_slice() {
                ["delete"] => Ok("delete".into()),
                ["compact", "delete"] => Ok("compact,delete".into()),
                ["compact"] => Err(
                    "cleanup.policy=compact alone ignores retention.bytes, so the topic would escape the scratch \
                     budget: use compact,delete (compaction, plus the size cap)"
                        .into(),
                ),
                _ => Err(format!("cleanup.policy must be delete or compact,delete, not {value:?}")),
            }
        }
        "retention.ms" => {
            if value.trim() == "-1" {
                Ok("-1".into())
            } else {
                int(60_000, 30 * 86_400_000).map(|v| v.to_string())
            }
        }
        "retention.bytes" => int(RETENTION_BYTES_MIN, RETENTION_BYTES_MAX).map(|v| v.to_string()),
        "min.insync.replicas" => int(1, REPLICATION_FACTOR as i64).map(|v| v.to_string()),
        _ => Err(format!(
            "{key} is not editable here: the console sets {}",
            EDITABLE.join(", ")
        )),
    }
}

/// The configs of a new scratch topic, before the admin's own values.
fn default_configs() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("cleanup.policy".into(), "delete".into()),
        (
            "retention.bytes".into(),
            RETENTION_BYTES_DEFAULT.to_string(),
        ),
        ("segment.bytes".into(), SEGMENT_BYTES.to_string()),
        ("min.insync.replicas".into(), "2".into()),
        ("compression.type".into(), "zstd".into()),
    ])
}

/// `retention.bytes` as the budget counts it: unset or unbounded counts as the maximum.
fn budget_retention(v: Option<&str>) -> i64 {
    v.and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(RETENTION_BYTES_MAX)
}

/// Bytes per broker the scratch topics may hold: Σ partitions × retention.bytes
/// (RF 3 on 3 brokers: each broker holds every partition). The active segment
/// adds up to `segment.bytes` per partition on top (DESIGN §8).
fn budget_used(usage: &BTreeMap<String, (i32, i64)>) -> i64 {
    usage.values().map(|(p, r)| i64::from(*p) * r).sum()
}

fn check_budget(
    s: &AppState,
    usage: &BTreeMap<String, (i32, i64)>,
    topic: &str,
    partitions: i32,
    retention: i64,
) -> Result<(), ApiError> {
    let mut after = usage.clone();
    after.insert(topic.to_owned(), (partitions, retention));
    let (before, needed) = (budget_used(usage), budget_used(&after));
    if needed > s.scratch_budget && needed > before {
        return Err(ApiError::Forbidden(format!(
            "the scratch topics would hold up to {} MiB per broker, over the budget of {} MiB \
             (Σ partitions × retention.bytes; {} MiB in use): lower retention.bytes or the partitions, \
             or delete a scratch topic",
            needed / MIB,
            s.scratch_budget / MIB,
            before / MIB
        )));
    }
    Ok(())
}

impl AppState {
    /// Each scratch topic's partitions and budgeted `retention.bytes`.
    async fn scratch_usage(&self) -> Result<BTreeMap<String, (i32, i64)>, ApiError> {
        let md = self.kafka.cluster().await?;
        let scratch: Vec<(String, i32)> = md
            .topics
            .iter()
            .filter(|t| t.name.starts_with(SCRATCH_PREFIX))
            .map(|t| (t.name.clone(), t.partitions.len() as i32))
            .collect();
        let names: Vec<String> = scratch.iter().map(|(n, _)| n.clone()).collect();
        let configs: HashMap<String, Vec<kafka::ConfigValue>> = self
            .kafka
            .topic_configs(&names)
            .await?
            .into_iter()
            .collect();
        Ok(scratch
            .into_iter()
            .map(|(name, p)| {
                let r = budget_retention(
                    configs
                        .get(&name)
                        .and_then(|c| kafka::config(c, "retention.bytes")),
                );
                (name, (p, r))
            })
            .collect())
    }

    /// A scratch topic that exists and no `KafkaTopic` owns: its partition count.
    async fn structural_target(&self, name: &str) -> Result<i32, ApiError> {
        if !name.starts_with(SCRATCH_PREFIX) {
            return Err(ApiError::Forbidden(format!(
                "{name} is not a scratch topic: structural changes (create, alter configs, add partitions, \
                 delete) are for {SCRATCH_PREFIX}* only, and the broker's ACLs refuse them elsewhere"
            )));
        }
        if let Some(cr) = self.kafka_topic_crs().await.get(name) {
            return Err(ApiError::Forbidden(format!(
                "{name} is managed by KafkaTopic {}/{}: change the CR in Git (the Topic Operator would revert this)",
                cr.pointer("/metadata/namespace")
                    .and_then(Value::as_str)
                    .unwrap_or("?"),
                cr.pointer("/metadata/name")
                    .and_then(Value::as_str)
                    .unwrap_or("?"),
            )));
        }
        api::ex11_topic(self, name).await
    }
}

/// `GET /api/scratch`: the caps the forms show, and what the scratch topics use.
pub async fn scratch(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let usage = s.scratch_usage().await?;
    Ok(Json(json!({
        "prefix": SCRATCH_PREFIX,
        "max_partitions": MAX_PARTITIONS,
        "replication_factor": REPLICATION_FACTOR,
        "retention_bytes": {"default": RETENTION_BYTES_DEFAULT, "min": RETENTION_BYTES_MIN, "max": RETENTION_BYTES_MAX},
        "segment_bytes": SEGMENT_BYTES,
        "editable": EDITABLE,
        "budget_bytes": s.scratch_budget,
        "used_bytes": budget_used(&usage),
        "topics": usage.iter().map(|(n, (p, r))| json!({"name": n, "partitions": p, "retention_bytes": r})).collect::<Vec<_>>(),
    })))
}

// ---------------------------------------------------------------- caller, audit

/// A verified viewer or admin who sent the CSRF header. The role is checked by
/// [`audited`], so a refused viewer's attempt is recorded too.
pub struct Caller(pub User);

impl FromRequestParts<Shared> for Caller {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &Shared) -> Result<Self, ApiError> {
        if parts.headers.get(CSRF_HEADER).and_then(|v| v.to_str().ok()) != Some(CSRF_VALUE) {
            return Err(ApiError::Forbidden(format!(
                "a change needs the header {CSRF_HEADER}: {CSRF_VALUE} (CSRF protection)"
            )));
        }
        let Viewer(user) = Viewer::from_request_parts(parts, state).await?;
        Ok(Caller(user))
    }
}

/// What a successful action reports: the audit's before/after, and the response.
pub(crate) struct Done {
    pub(crate) before: Option<Value>,
    pub(crate) after: Option<Value>,
    pub(crate) body: Value,
}

/// Run `action` for an admin, refuse it for anyone else, and write one audit
/// record either way. An action that succeeded but couldn't be audited answers
/// 502, saying it was applied.
pub(crate) async fn audited(
    s: &AppState,
    user: &User,
    action: Action,
    run: impl Future<Output = Result<Done, ApiError>>,
) -> Result<Json<Value>, ApiError> {
    if !user.admin {
        let msg = format!(
            "{} is not {ADMIN_ROLE}: admin actions need that role (group kafka-admins)",
            user.username
        );
        if let Err(e) = s
            .auditor
            .write(
                user,
                &action,
                Outcome::Denied,
                None,
                None,
                Some(msg.clone()),
            )
            .await
        {
            tracing::warn!(error = format!("{e:#}"), "audit of a denied action failed");
        }
        return Err(ApiError::Auth(AuthError::Forbidden(msg)));
    }
    match run.await {
        Ok(done) => {
            s.auditor
                .write(user, &action, Outcome::Ok, done.before, done.after, None)
                .await
                .map_err(|e| {
                    ApiError::Upstream(anyhow::anyhow!(
                        "{} on {} was applied, but its audit record failed: {e:#}",
                        action.name,
                        action.target
                    ))
                })?;
            Ok(Json(done.body))
        }
        Err(err) => {
            let outcome = if err.is_denial() {
                Outcome::Denied
            } else {
                Outcome::Error
            };
            if let Err(e) = s
                .auditor
                .write(user, &action, outcome, None, None, Some(err.message()))
                .await
            {
                tracing::warn!(error = format!("{e:#}"), "audit of a failed action failed");
            }
            Err(err)
        }
    }
}

/// Run a slow action to its end even if the caller goes away. Axum drops the
/// handler when the connection closes (Envoy's route timeout, a closed tab): that
/// would leave a two-step action half done, and unaudited.
pub(crate) async fn to_the_end<T: Send + 'static>(
    action: impl Future<Output = Result<T, ApiError>> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::spawn(action)
        .await
        .map_err(|e| ApiError::Upstream(anyhow::anyhow!("the action failed: {e}")))?
}

fn confirm(given: Option<&str>, expected: &str) -> Result<(), ApiError> {
    if given == Some(expected) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(format!(
            "type {expected:?} in `confirm` to confirm"
        )))
    }
}

/// A broker's refusal, as the API reports it.
fn refused(what: &str, code: RDKafkaErrorCode) -> ApiError {
    use RDKafkaErrorCode as C;
    let msg = format!("{what}: the broker answered {code}");
    match code {
        C::TopicAlreadyExists => ApiError::Conflict(msg),
        C::TopicAuthorizationFailed
        | C::GroupAuthorizationFailed
        | C::ClusterAuthorizationFailed => {
            ApiError::Forbidden(format!("{msg} (the console's ACLs don't allow it)"))
        }
        C::UnknownTopicOrPartition | C::GroupIdNotFound => ApiError::NotFound(msg),
        C::NonEmptyGroup | C::UnknownMemberId => ApiError::Conflict(msg),
        C::PolicyViolation
        | C::InvalidPartitions
        | C::InvalidReplicationFactor
        | C::InvalidConfig
        | C::InvalidRequest => ApiError::BadRequest(msg),
        _ => ApiError::Upstream(anyhow::anyhow!(msg)),
    }
}

fn kafka_error(what: &str, e: rdkafka::error::KafkaError) -> ApiError {
    match e.rdkafka_error_code() {
        Some(code) => refused(what, code),
        None => ApiError::Upstream(anyhow::anyhow!("{what}: {e}")),
    }
}

fn admin_options() -> AdminOptions {
    AdminOptions::new()
        .request_timeout(Some(TIMEOUT))
        .operation_timeout(Some(TIMEOUT))
}

/// Metadata comes from any broker: wait (≤ 5 s) until it shows the change.
async fn await_metadata(s: &AppState, name: &str, present: bool) {
    for _ in 0..20 {
        if matches!(s.kafka.topic(name).await, Ok(t) if t.is_some() == present) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

// ---------------------------------------------------------------- scratch topics

#[derive(Debug, Deserialize)]
pub struct CreateTopic {
    pub name: String,
    pub partitions: i32,
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
}

/// `POST /api/topics`: create a scratch topic (RF 3, 4 MiB segments, zstd).
pub async fn create_topic(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<CreateTopic>,
) -> Result<Json<Value>, ApiError> {
    let action = Action {
        name: "create-topic",
        target: format!("topic/{}", req.name),
        parameters: json!({"partitions": req.partitions, "configs": req.configs}),
    };
    audited(&s, &user, action, async {
        check_scratch_name(&req.name).map_err(ApiError::BadRequest)?;
        if !(1..=MAX_PARTITIONS).contains(&req.partitions) {
            return Err(ApiError::BadRequest(format!(
                "a scratch topic has 1..={MAX_PARTITIONS} partitions"
            )));
        }
        let mut configs = default_configs();
        for (k, v) in &req.configs {
            configs.insert(k.clone(), check_config(k, v).map_err(ApiError::BadRequest)?);
        }
        let usage = s.scratch_usage().await?;
        if usage.contains_key(&req.name) {
            return Err(ApiError::Conflict(format!("topic {} exists", req.name)));
        }
        let retention = budget_retention(configs.get("retention.bytes").map(String::as_str));
        check_budget(&s, &usage, &req.name, req.partitions, retention)?;
        let topic = configs.iter().fold(
            NewTopic::new(
                &req.name,
                req.partitions,
                TopicReplication::Fixed(REPLICATION_FACTOR),
            ),
            |t, (k, v)| t.set(k, v),
        );
        let results = s
            .kafka
            .admin
            .create_topics([&topic], &admin_options())
            .await
            .map_err(|e| kafka_error("CreateTopics", e))?;
        for r in results {
            r.map_err(|(t, code)| refused(&format!("CreateTopics {t}"), code))?;
        }
        await_metadata(&s, &req.name, true).await;
        let after = json!({
            "partitions": req.partitions,
            "replication_factor": REPLICATION_FACTOR,
            "configs": configs,
        });
        Ok(Done {
            before: None,
            body: json!({"topic": req.name, "created": after}),
            after: Some(after),
        })
    })
    .await
}

#[derive(Debug, Deserialize)]
pub struct AlterConfigs {
    /// key → new value, or null to remove the topic's override.
    pub configs: BTreeMap<String, Option<String>>,
}

/// `PATCH /api/topics/{name}/configs`. Kafka's AlterConfigs (the API librdkafka
/// wraps here) replaces **every** dynamic config of the topic, so this sends the
/// topic's current overrides with the changes merged in; a plain send of the
/// changed keys would silently reset the others (segment.bytes, compression).
pub async fn alter_configs(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Json(req): Json<AlterConfigs>,
) -> Result<Json<Value>, ApiError> {
    let action = Action {
        name: "alter-configs",
        target: format!("topic/{name}"),
        parameters: json!({"configs": req.configs}),
    };
    audited(&s, &user, action, async {
        if req.configs.is_empty() {
            return Err(ApiError::BadRequest("no configs to change".into()));
        }
        let partitions = s.structural_target(&name).await?;
        let current = s
            .kafka
            .topic_configs(std::slice::from_ref(&name))
            .await?
            .into_iter()
            .next()
            .map(|(_, c)| c)
            .unwrap_or_default();
        let mut overrides: BTreeMap<String, String> = current
            .iter()
            .filter(|e| e.source == "dynamic-topic" && !e.is_sensitive)
            .filter_map(|e| Some((e.name.clone(), e.value.clone()?)))
            .collect();
        let mut before = serde_json::Map::new();
        let mut after = serde_json::Map::new();
        for (k, v) in &req.configs {
            before.insert(k.clone(), json!(kafka::config(&current, k)));
            match v {
                Some(v) => {
                    let v = check_config(k, v).map_err(ApiError::BadRequest)?;
                    after.insert(k.clone(), json!(v));
                    overrides.insert(k.clone(), v);
                }
                None if k == "retention.bytes" => {
                    return Err(ApiError::BadRequest(
                        "retention.bytes can't go back to the broker default (unbounded): scratch topics keep a cap"
                            .into(),
                    ));
                }
                None if EDITABLE.contains(&k.as_str()) => {
                    after.insert(k.clone(), Value::Null);
                    overrides.remove(k);
                }
                None => {
                    return Err(ApiError::BadRequest(
                        check_config(k, "").unwrap_err(),
                    ));
                }
            }
        }
        if req.configs.contains_key("retention.bytes") {
            let usage = s.scratch_usage().await?;
            let retention = budget_retention(overrides.get("retention.bytes").map(String::as_str));
            check_budget(&s, &usage, &name, partitions, retention)?;
        }
        let alter = overrides.iter().fold(
            AlterConfig::new(ResourceSpecifier::Topic(&name)),
            |a, (k, v)| a.set(k, v),
        );
        let results = s
            .kafka
            .admin
            .alter_configs([&alter], &admin_options())
            .await
            .map_err(|e| kafka_error("AlterConfigs", e))?;
        for r in results {
            r.map_err(|(_, code)| refused(&format!("AlterConfigs {name}"), code))?;
        }
        let (before, after) = (Value::Object(before), Value::Object(after));
        Ok(Done {
            body: json!({"topic": name, "before": before, "after": after}),
            before: Some(before),
            after: Some(after),
        })
    })
    .await
}

#[derive(Debug, Deserialize)]
pub struct Confirmed {
    pub confirm: Option<String>,
}

/// `DELETE /api/topics/{name}` with `{"confirm": "<name>"}`.
pub async fn delete_topic(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Json(req): Json<Confirmed>,
) -> Result<Json<Value>, ApiError> {
    let action = Action {
        name: "delete-topic",
        target: format!("topic/{name}"),
        parameters: json!({}),
    };
    audited(&s, &user, action, async {
        let partitions = s.structural_target(&name).await?;
        confirm(req.confirm.as_deref(), &name)?;
        let marks = s.kafka.watermarks(&name, (0..partitions).collect()).await?;
        let records: i64 = marks.iter().map(|(_, lo, hi)| (hi - lo).max(0)).sum();
        let results = s
            .kafka
            .admin
            .delete_topics(&[&name], &admin_options())
            .await
            .map_err(|e| kafka_error("DeleteTopics", e))?;
        for r in results {
            r.map_err(|(t, code)| refused(&format!("DeleteTopics {t}"), code))?;
        }
        await_metadata(&s, &name, false).await;
        let before = json!({"partitions": partitions, "records": records});
        Ok(Done {
            body: json!({"topic": name, "deleted": before}),
            before: Some(before),
            after: None,
        })
    })
    .await
}

#[derive(Debug, Deserialize)]
pub struct AddPartitions {
    pub count: i32,
    pub confirm: Option<String>,
}

/// `POST /api/topics/{name}/partitions`: grow a scratch topic to `count` partitions.
pub async fn add_partitions(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Json(req): Json<AddPartitions>,
) -> Result<Json<Value>, ApiError> {
    let action = Action {
        name: "add-partitions",
        target: format!("topic/{name}"),
        parameters: json!({"count": req.count}),
    };
    audited(&s, &user, action, async {
        let n = s.structural_target(&name).await?;
        confirm(req.confirm.as_deref(), &name)?;
        if req.count <= n || req.count > MAX_PARTITIONS {
            return Err(ApiError::BadRequest(format!(
                "{name} has {n} partitions: the new count must be in {}..={MAX_PARTITIONS} (Kafka never removes partitions)",
                n + 1
            )));
        }
        let usage = s.scratch_usage().await?;
        let retention = usage.get(&name).map_or(RETENTION_BYTES_MAX, |(_, r)| *r);
        check_budget(&s, &usage, &name, req.count, retention)?;
        let grow = NewPartitions::new(&name, req.count as usize);
        let results = s
            .kafka
            .admin
            .create_partitions([&grow], &admin_options())
            .await
            .map_err(|e| kafka_error("CreatePartitions", e))?;
        for r in results {
            r.map_err(|(t, code)| refused(&format!("CreatePartitions {t}"), code))?;
        }
        Ok(Done {
            body: json!({
                "topic": name, "partitions": {"before": n, "after": req.count},
                "warning": format!(
                    "keys now map to murmur2(key) mod {} instead of mod {n}: a key's new records can land on another \
                     partition than its old ones, so per-key order across the change is lost", req.count),
            }),
            before: Some(json!({"partitions": n})),
            after: Some(json!({"partitions": req.count})),
        })
    })
    .await
}

#[derive(Debug, Deserialize)]
pub struct ProduceRequest {
    pub partition: Option<i32>,
    pub key: Option<String>,
    /// The record's value as text; null sends a tombstone.
    pub value: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

/// `POST /api/topics/{name}/produce`: one record into a scratch topic (the
/// BFF's producer: idempotent, acks=all, murmur2 like Java's).
pub async fn produce(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Json(req): Json<ProduceRequest>,
) -> Result<Json<Value>, ApiError> {
    let action = Action {
        name: "produce",
        target: format!("topic/{name}"),
        parameters: json!({
            "partition": req.partition,
            "key": req.key,
            "value_bytes": req.value.as_ref().map(String::len),
            "headers": req.headers.keys().collect::<Vec<_>>(),
        }),
    };
    audited(&s, &user, action, async {
        if !name.starts_with(SCRATCH_PREFIX) {
            return Err(ApiError::Forbidden(format!(
                "the console produces to {SCRATCH_PREFIX}* topics only; {name} has its own producer"
            )));
        }
        let n = api::ex11_topic(&s, &name).await?;
        if let Some(p) = req.partition.filter(|p| !(0..n).contains(p)) {
            return Err(ApiError::BadRequest(format!(
                "partition {p} does not exist (0..{n})"
            )));
        }
        if req
            .value
            .as_ref()
            .is_some_and(|v| v.len() > MAX_VALUE_BYTES)
        {
            return Err(ApiError::BadRequest(format!(
                "the value is over {} KiB",
                MAX_VALUE_BYTES / 1024
            )));
        }
        let headers = req.headers.iter().fold(OwnedHeaders::new(), |h, (k, v)| {
            h.insert(Header {
                key: k,
                value: Some(v.as_bytes()),
            })
        });
        let mut record: FutureRecord<'_, str, str> = FutureRecord::to(&name).headers(headers);
        if let Some(k) = &req.key {
            record = record.key(k);
        }
        if let Some(v) = &req.value {
            record = record.payload(v);
        }
        if let Some(p) = req.partition {
            record = record.partition(p);
        }
        let d = s
            .auditor
            .producer()
            .send(record, TIMEOUT)
            .await
            .map_err(|(e, _)| kafka_error(&format!("Produce {name}"), e))?;
        let after = json!({"partition": d.partition, "offset": d.offset});
        Ok(Done {
            body: json!({"topic": name, "partition": d.partition, "offset": d.offset}),
            before: None,
            after: Some(after),
        })
    })
    .await
}

// ---------------------------------------------------------------- delete records

#[derive(Debug, Deserialize)]
pub struct DeleteBefore {
    pub partition: i32,
    /// Delete every record before this offset; none = up to the log end (all).
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct DeleteRecords {
    pub confirm: Option<String>,
    pub partitions: Vec<DeleteBefore>,
}

/// `POST /api/topics/{name}/delete-records`: DeleteRecords (Kafka's "truncate
/// from the front") on any `ex11.*` topic but the audit trail. The log start
/// offset moves; consumers behind it get OFFSET_OUT_OF_RANGE and fall back to
/// `auto.offset.reset`. Compacted topics refuse it (POLICY_VIOLATION).
pub async fn delete_records(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(name): Path<String>,
    Json(req): Json<DeleteRecords>,
) -> Result<Json<Value>, ApiError> {
    let target = match req.partitions.as_slice() {
        [one] => format!("topic/{name}/partition/{}", one.partition),
        _ => format!("topic/{name}"),
    };
    let action = Action {
        name: "delete-records",
        target,
        parameters: json!({
            "partitions": req.partitions.iter().map(|d| json!({"partition": d.partition, "before_offset": d.offset})).collect::<Vec<_>>(),
        }),
    };
    audited(&s, &user, action, async {
        if name == topics::AUDIT {
            return Err(ApiError::Forbidden(format!(
                "{name} is the console's audit trail: the console never deletes from it"
            )));
        }
        let n = api::ex11_topic(&s, &name).await?;
        confirm(req.confirm.as_deref(), &name)?;
        if req.partitions.is_empty() {
            return Err(ApiError::BadRequest("no partitions given".into()));
        }
        let mut parts: Vec<i32> = req.partitions.iter().map(|d| d.partition).collect();
        parts.sort_unstable();
        parts.dedup();
        if parts.len() != req.partitions.len() || parts.iter().any(|p| !(0..n).contains(p)) {
            return Err(ApiError::BadRequest(format!(
                "each partition once, in 0..{n}"
            )));
        }
        let marks: HashMap<i32, (i64, i64)> = s
            .kafka
            .watermarks(&name, parts)
            .await?
            .into_iter()
            .map(|(p, lo, hi)| (p, (lo, hi)))
            .collect();
        let mut tpl = TopicPartitionList::new();
        let mut before = Vec::new();
        for d in &req.partitions {
            let (lo, hi) = marks[&d.partition];
            let offset = d.offset.unwrap_or(hi);
            if !(lo..=hi).contains(&offset) {
                return Err(ApiError::BadRequest(format!(
                    "partition {}: the offset must be in {lo}..={hi} (log start..log end), not {offset}",
                    d.partition
                )));
            }
            tpl.add_partition_offset(&name, d.partition, Offset::Offset(offset))
                .map_err(|e| ApiError::Upstream(e.into()))?;
            before.push(json!({"partition": d.partition, "log_start_offset": lo, "log_end_offset": hi, "before_offset": offset}));
        }
        let result = s
            .kafka
            .admin
            .delete_records(&tpl, &admin_options())
            .await
            .map_err(|e| kafka_error("DeleteRecords", e))?;
        let mut after = Vec::new();
        for e in result.elements() {
            if let Err(err) = e.error() {
                return Err(kafka_error(
                    &format!("DeleteRecords {name}/{}", e.partition()),
                    err,
                ));
            }
            after.push(json!({"partition": e.partition(), "log_start_offset": e.offset().to_raw()}));
        }
        let (before, after) = (Value::Array(before), Value::Array(after));
        Ok(Done {
            body: json!({"topic": name, "before": before, "after": after}),
            before: Some(before),
            after: Some(after),
        })
    })
    .await
}

// ---------------------------------------------------------------- reset group offsets

#[derive(Debug, Clone, Deserialize)]
pub struct ResetQuery {
    pub topic: String,
    /// `earliest`, `latest`, `timestamp` or `offset`.
    pub to: String,
    pub timestamp: Option<String>,
    pub offset: Option<i64>,
    /// One partition; none = every partition of the topic.
    pub partition: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct ResetRequest {
    #[serde(flatten)]
    pub query: ResetQuery,
    pub confirm: Option<String>,
}

enum Target {
    Earliest,
    Latest,
    Timestamp(i64),
    Offset(i64),
}

fn parse_target(q: &ResetQuery) -> Result<Target, ApiError> {
    let bad = |m: &str| ApiError::BadRequest(m.to_owned());
    match q.to.as_str() {
        "earliest" => Ok(Target::Earliest),
        "latest" => Ok(Target::Latest),
        "timestamp" => q
            .timestamp
            .as_deref()
            .ok_or_else(|| bad("to=timestamp needs a timestamp (epoch ms or RFC 3339)"))
            .and_then(|t| browse::parse_timestamp(t).map_err(ApiError::BadRequest))
            .map(Target::Timestamp),
        "offset" => q
            .offset
            .ok_or_else(|| bad("to=offset needs an offset"))
            .map(Target::Offset),
        other => Err(ApiError::BadRequest(format!(
            "to must be earliest, latest, timestamp or offset, not {other}"
        ))),
    }
}

/// What a reset would do: per partition, the committed offset and the new one.
async fn reset_plan(s: &AppState, id: &str, q: &ResetQuery) -> Result<Value, ApiError> {
    let not_found = || ApiError::NotFound(format!("group {id}"));
    if !id.starts_with(PREFIX) {
        return Err(not_found());
    }
    let target = parse_target(q)?;
    let (desc, committed) = tokio::join!(
        s.kafka.describe_groups(vec![id.to_owned()]),
        s.kafka.committed(id),
    );
    let desc = desc?.into_iter().next().ok_or_else(not_found)?;
    let committed = committed?;
    if (desc.error.is_some() || desc.state.eq_ignore_ascii_case("dead")) && committed.is_empty() {
        return Err(not_found());
    }
    let n = api::ex11_topic(s, &q.topic).await?;
    let parts: Vec<i32> = match q.partition {
        Some(p) if !(0..n).contains(&p) => {
            return Err(ApiError::BadRequest(format!(
                "partition {p} does not exist (0..{n})"
            )));
        }
        Some(p) => vec![p],
        None => (0..n).collect(),
    };
    let marks = s.kafka.watermarks(&q.topic, parts.clone()).await?;
    let found: HashMap<i32, i64> = match target {
        Target::Timestamp(ts) => {
            let (env, topic, parts) = (s.kafka.env.clone(), q.topic.clone(), parts.clone());
            tokio::task::spawn_blocking(move || -> anyhow::Result<HashMap<i32, i64>> {
                let c = browse::consumer(&env, true)?;
                let mut tpl = TopicPartitionList::new();
                for p in &parts {
                    tpl.add_partition_offset(&topic, *p, Offset::Offset(ts))?;
                }
                let out = c.offsets_for_times(tpl, TIMEOUT)?;
                Ok(out
                    .elements()
                    .iter()
                    .filter_map(|e| match e.offset() {
                        Offset::Offset(o) => Some((e.partition(), o)),
                        _ => None,
                    })
                    .collect())
            })
            .await
            .map_err(|e| ApiError::Upstream(e.into()))??
        }
        _ => HashMap::new(),
    };
    let commits: HashMap<i32, i64> = committed
        .iter()
        .filter(|c| c.topic == q.topic && c.offset >= 0)
        .map(|c| (c.partition, c.offset))
        .collect();
    let rows: Vec<Value> = marks
        .iter()
        .map(|&(p, lo, hi)| {
            let wanted = match target {
                Target::Earliest => lo,
                Target::Latest => hi,
                // No record at or after the time: the log end.
                Target::Timestamp(_) => found.get(&p).copied().unwrap_or(hi),
                Target::Offset(o) => o,
            };
            let to = wanted.clamp(lo, hi);
            json!({
                "partition": p, "committed": commits.get(&p), "log_start": lo, "log_end": hi,
                "to": to, "clamped": to != wanted,
            })
        })
        .collect();
    let empty = desc.members.is_empty() && desc.state.eq_ignore_ascii_case("empty");
    let members: Vec<&str> = desc.members.iter().map(|m| m.client_id.as_str()).collect();
    Ok(json!({
        "group": id, "topic": q.topic, "state": desc.state, "protocol": desc.protocol,
        "members": members, "empty": empty, "partitions": rows,
    }))
}

/// `GET /api/groups/{id}/reset-offsets?topic=&to=…`: the preview (any viewer).
pub async fn reset_preview(
    _: Viewer,
    State(s): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<ResetQuery>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(reset_plan(&s, &id, &q).await?))
}

/// `POST /api/groups/{id}/reset-offsets`: commit the preview's offsets, only
/// while the group is empty (a member would overwrite them at its next commit,
/// and the coordinator refuses commits from outside a live generation).
pub async fn reset_offsets(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(id): Path<String>,
    Json(req): Json<ResetRequest>,
) -> Result<Json<Value>, ApiError> {
    let q = req.query.clone();
    let action = Action {
        name: "reset-offsets",
        target: format!("group/{id}"),
        parameters: json!({
            "topic": q.topic, "to": q.to, "timestamp": q.timestamp, "offset": q.offset, "partition": q.partition,
        }),
    };
    audited(&s, &user, action, async {
        let plan = reset_plan(&s, &id, &q).await?;
        if plan["empty"] != json!(true) {
            let members: Vec<&str> = plan["members"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            return Err(ApiError::Conflict(format!(
                "group {id} is {} with {} member(s) ({}): offsets can only be reset while it is empty, so stop its consumers first",
                plan["state"].as_str().unwrap_or("?"),
                members.len(),
                members.join(", ")
            )));
        }
        confirm(req.confirm.as_deref(), &id)?;
        let rows = plan["partitions"].as_array().cloned().unwrap_or_default();
        let offsets: Vec<(String, i32, i64)> = rows
            .iter()
            .filter_map(|r| {
                Some((
                    q.topic.clone(),
                    i32::try_from(r["partition"].as_i64()?).ok()?,
                    r["to"].as_i64()?,
                ))
            })
            .collect();
        let results = s.kafka.alter_offsets(&id, offsets).await?;
        let failed: Vec<String> = results
            .iter()
            .filter_map(|c| Some(format!("{}/{}: {}", c.topic, c.partition, c.error.as_ref()?)))
            .collect();
        if !failed.is_empty() {
            return Err(ApiError::Upstream(anyhow::anyhow!(
                "OffsetCommit {id}: {}",
                failed.join("; ")
            )));
        }
        let before: Vec<Value> = rows
            .iter()
            .map(|r| json!({"topic": q.topic, "partition": r["partition"], "committed": r["committed"]}))
            .collect();
        let after: Vec<Value> = results
            .iter()
            .map(|c| json!({"topic": c.topic, "partition": c.partition, "offset": c.offset}))
            .collect();
        let (before, after) = (Value::Array(before), Value::Array(after));
        Ok(Done {
            body: json!({"group": id, "topic": q.topic, "before": before, "after": after}),
            before: Some(before),
            after: Some(after),
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_action_outlives_its_caller() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let action = to_the_end(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let _ = tx.send(());
            Ok(())
        });
        let route = tokio::time::timeout(Duration::from_millis(5), action).await;
        assert!(route.is_err(), "the caller gave up first");
        rx.await.expect("the action still finished");
    }

    #[test]
    fn scratch_names() {
        assert!(check_scratch_name("ex11.scratch.g6-20261221").is_ok());
        assert!(check_scratch_name("ex11.scratch.a.b_c").is_ok());
        for bad in [
            "ex11.markets.trades.v1",
            "ex11.scratch.",
            "ex11.scratch.-x",
            "ex11.scratch.Upper",
            "ex11.scratch.a b",
        ] {
            assert!(check_scratch_name(bad).is_err(), "{bad}");
        }
        assert!(check_scratch_name(&format!("ex11.scratch.{}", "a".repeat(120))).is_err());
    }

    #[test]
    fn configs_are_checked_and_normalised() {
        assert_eq!(
            check_config("cleanup.policy", "delete, compact").unwrap(),
            "compact,delete"
        );
        assert!(
            check_config("cleanup.policy", "compact")
                .unwrap_err()
                .contains("compact,delete")
        );
        assert_eq!(check_config("retention.ms", "-1").unwrap(), "-1");
        assert!(check_config("retention.ms", "1000").is_err());
        assert_eq!(
            check_config("retention.bytes", " 16777216 ").unwrap(),
            "16777216"
        );
        assert!(check_config("retention.bytes", "-1").is_err());
        assert!(check_config("retention.bytes", &(RETENTION_BYTES_MAX + 1).to_string()).is_err());
        assert_eq!(check_config("min.insync.replicas", "3").unwrap(), "3");
        assert!(check_config("min.insync.replicas", "4").is_err());
        assert!(check_config("segment.bytes", "1048576").is_err());
    }

    #[test]
    fn the_budget_counts_partitions_times_retention() {
        let usage = BTreeMap::from([
            (
                "ex11.scratch.a".to_owned(),
                (6, budget_retention(Some("8388608"))),
            ),
            // An unbounded topic (created outside the console) counts as the maximum.
            (
                "ex11.scratch.b".to_owned(),
                (1, budget_retention(Some("-1"))),
            ),
        ]);
        assert_eq!(budget_used(&usage), 6 * 8 * MIB + 32 * MIB);
        assert_eq!(budget_retention(None), RETENTION_BYTES_MAX);
    }
}
