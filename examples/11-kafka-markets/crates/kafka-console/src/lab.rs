//! The Lab area (K.3b, DESIGN §5.1, §6): a form over the control plane. The BFF
//! reads the compacted `ex11.lab.control.v1` (spec) and `ex11.lab.state.v1`
//! (status) from the beginning at start, by `assign` without a group, and keeps
//! tailing them, so what the page shows survives a restart of the BFF or of a
//! component. Changes are `kafka-admin` only, audited like the Cluster area's
//! admin actions, and written as the next `generation` of the component's key:
//! * `PATCH /api/lab/{component}`: a merge patch of the spec (`null` removes an
//!   override, back to the Git default);
//! * `POST /api/lab/{component}/presets/{name}`: a named patch;
//! * `DELETE /api/lab/{component}`: a tombstone (every field back to the Git
//!   default), its generation in the `ex11_generation` header.
//!
//! A record is checked against `control.v1.json` and by the component's own rules
//! (for `market-sim`, the `Knobs::apply` it runs itself) before it is written.
//! Changes that disrupt the data need a typed confirmation (the component's name).
//! Each component adds its entry to [`components`] in the step that builds it.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Json;
use axum::extract::{Path, State};
use ex11_common::control::{
    AuditorKnobs, AuditorSpec, ControlKind, ControlRecord, GENERATION_HEADER, LakeSinkKnobs,
    LakeSinkSpec, MarketSimSpec, StateBody, StateRecord, Status, header_generation,
};
use ex11_common::kafka::KafkaEnv;
use ex11_common::{schemas, topics};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::FutureRecord;
use rdkafka::util::Timeout;
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::admin::{Caller, Done, audited};
use crate::api::{ApiError, AppState, Shared, Viewer};
use crate::audit::Action;

// ---------------------------------------------------------------- components

/// When a field's change takes effect (shown next to it in the form); unlisted fields apply live.
pub const NEXT_DAY: &str = "next simulated day";
pub const NEW_SESSION: &str = "restarts the producer session";
pub const NEXT_BATCH: &str = "next batch";
pub const REBUILDS: &str = "rebuilds the consumer (a rebalance)";

#[derive(Debug, Clone, Serialize)]
pub struct Preset {
    pub name: &'static str,
    pub description: &'static str,
    /// A merge patch: `null` removes the override (the Git default).
    pub patch: Value,
}

pub struct Component {
    pub name: &'static str,
    pub title: &'static str,
    /// `producer`, `consumer` or `job`: the panel it gets.
    pub role: &'static str,
    /// The sub-schema of `control.v1.json` its spec follows.
    pub schema_def: &'static str,
    /// The Git defaults, resolved.
    pub defaults: Value,
    /// Field → when a change applies; fields not listed apply live.
    pub applies: BTreeMap<&'static str, &'static str>,
    /// Fields whose change disrupts the data: a typed confirmation is required.
    pub disruptive: &'static [&'static str],
    pub presets: Vec<Preset>,
    /// The spec resolved against the Git defaults, by the component's own rules.
    pub desired: fn(&Value) -> Result<Value, String>,
}

fn market_sim_desired(spec: &Value) -> Result<Value, String> {
    let spec: MarketSimSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = market_sim::config::Config::defaults()
        .knobs
        .apply(&spec)
        .map_err(|e| format!("{e:#}"))?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

fn lake_sink_desired(spec: &Value) -> Result<Value, String> {
    let spec: LakeSinkSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = LakeSinkKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

fn auditor_desired(spec: &Value) -> Result<Value, String> {
    let spec: AuditorSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = AuditorKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

/// The lab's components (K.3b: the producer; K.4a: lake-sink and the auditor; K.4b and K.5 add theirs).
pub fn components() -> Vec<Component> {
    let defaults = market_sim::config::Config::defaults().knobs;
    let burst = (defaults.rate * 10.0).min(2000.0);
    vec![
        Component {
            name: "market-sim",
            title: "Producer: market-sim",
            role: "producer",
            schema_def: "market_sim_spec",
            defaults: serde_json::to_value(&defaults).unwrap_or_default(),
            applies: BTreeMap::from([
                ("universe", NEXT_DAY),
                ("seed", NEXT_DAY),
                ("delivery", NEW_SESSION),
                ("acks", NEW_SESSION),
                ("linger_ms", NEW_SESSION),
            ]),
            disruptive: &["universe", "seed", "delivery", "partitioner", "key_mode"],
            presets: vec![
                Preset {
                    name: "default",
                    description: "universe, speed and rate back to the Git defaults",
                    patch: json!({"universe": null, "speed": null, "rate": null}),
                },
                Preset {
                    name: "small-fast",
                    description: "22 instruments at 60x: a simulated day in 6.5 minutes",
                    patch: json!({"universe": 22, "speed": 60}),
                },
                Preset {
                    name: "burst",
                    description: "10x the default rate",
                    patch: json!({"rate": burst}),
                },
            ],
            desired: market_sim_desired,
        },
        Component {
            name: "lake-sink",
            title: "Consumer: lake-sink",
            role: "consumer",
            schema_def: "lake_sink_spec",
            defaults: serde_json::to_value(LakeSinkKnobs::default()).unwrap_or_default(),
            applies: BTreeMap::from([
                ("max_records", NEXT_BATCH),
                ("rotate_s", NEXT_BATCH),
                ("quotes", REBUILDS),
                ("group_protocol", REBUILDS),
                ("assignor", REBUILDS),
            ]),
            // A replay across a change of the batch boundaries cuts other batches than the
            // uploaded ones: the lake gets overlapping objects (DESIGN §7.1).
            disruptive: &["max_records", "rotate_s"],
            presets: vec![
                Preset {
                    name: "default",
                    description: "batch and upload settings back to the Git defaults",
                    patch: json!({"max_records": null, "rotate_s": null,
                                  "upload_delay_ms": null, "upload_queue": null}),
                },
                Preset {
                    name: "fast-batches",
                    description: "a batch per 30 s of record time: objects appear quickly",
                    patch: json!({"rotate_s": 30}),
                },
                Preset {
                    name: "slow-sink",
                    description: "5 s per upload and a queue of 2: backpressure pauses the sink (B4)",
                    patch: json!({"upload_delay_ms": 5000, "upload_queue": 2}),
                },
            ],
            desired: lake_sink_desired,
        },
        Component {
            name: "auditor",
            title: "Consumer: market-auditor",
            role: "consumer",
            schema_def: "auditor_spec",
            defaults: serde_json::to_value(AuditorKnobs::default()).unwrap_or_default(),
            applies: BTreeMap::from([(
                "reset_view",
                "rebuilds the view from the start of the simulated day",
            )]),
            disruptive: &[],
            presets: vec![],
            desired: auditor_desired,
        },
    ]
}

// ---------------------------------------------------------------- the view

/// The latest record of a component's spec key.
#[derive(Debug, Clone, Serialize)]
pub struct ControlEntry {
    pub generation: u64,
    /// A tombstone: every field is the Git default.
    pub reset: bool,
    pub updated_at: Option<String>,
    pub updated_by: Option<String>,
    pub spec: Value,
    pub offset: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct InstanceStatus {
    pub instance: String,
    pub updated_at: String,
    #[serde(flatten)]
    pub status: Status,
}

#[derive(Debug, Default)]
struct View {
    loaded: bool,
    /// component → its spec record.
    control: BTreeMap<String, ControlEntry>,
    /// state key `<component>/<instance>` → (component, status).
    status: BTreeMap<String, (String, InstanceStatus)>,
}

pub struct Lab {
    pub components: Vec<Component>,
    view: RwLock<View>,
    /// One change at a time: the next generation is read and written under it.
    write: tokio::sync::Mutex<()>,
    validator: schemas::Validator,
}

impl Lab {
    pub fn new() -> Result<Self> {
        Ok(Self {
            components: components(),
            view: RwLock::default(),
            write: tokio::sync::Mutex::new(()),
            validator: schemas::validator("control.v1")?,
        })
    }

    fn component(&self, name: &str) -> Result<&Component, ApiError> {
        self.components
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| ApiError::NotFound(format!("lab component {name}")))
    }

    fn apply_control(
        &self,
        key: &str,
        payload: Option<&[u8]>,
        generation_header: Option<u64>,
        offset: i64,
    ) {
        if key.contains('/') {
            return; // runs (`<component>/run/<id>`): K.4's panel
        }
        let entry = match payload {
            None => ControlEntry {
                generation: generation_header.unwrap_or(0),
                reset: true,
                updated_at: None,
                updated_by: None,
                spec: json!({}),
                offset,
            },
            Some(bytes) => match serde_json::from_slice::<ControlRecord>(bytes) {
                Ok(r) if r.kind == ControlKind::Spec => ControlEntry {
                    generation: r.generation,
                    reset: false,
                    updated_at: Some(r.updated_at),
                    updated_by: Some(r.updated_by),
                    spec: r.spec,
                    offset,
                },
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(key, offset, error = %e, "ignoring an unreadable control record");
                    return;
                }
            },
        };
        let mut v = self.view.write().expect("lab view lock");
        // The tail can deliver a record this BFF already wrote into the view.
        if v.control.get(key).is_none_or(|e| e.offset <= offset) {
            v.control.insert(key.to_owned(), entry);
        }
    }

    fn apply_state(&self, key: &str, payload: Option<&[u8]>) {
        let rec = payload.and_then(|p| serde_json::from_slice::<StateRecord>(p).ok());
        let mut v = self.view.write().expect("lab view lock");
        match rec {
            Some(StateRecord {
                component,
                instance,
                updated_at,
                body: StateBody::Status(status),
            }) => {
                v.status.insert(
                    key.to_owned(),
                    (
                        component,
                        InstanceStatus {
                            instance,
                            updated_at,
                            status,
                        },
                    ),
                );
            }
            // A day or run record has its own key; a tombstone removes a status.
            Some(_) => {}
            None => {
                v.status.remove(key);
            }
        }
    }

    /// The next generation of a component's key: above its spec record and above
    /// every generation an instance reports, so it keeps increasing after
    /// compaction drops an old tombstone.
    fn next_generation(&self, component: &str) -> u64 {
        let v = self.view.read().expect("lab view lock");
        let spec = v.control.get(component).map(|e| e.generation);
        let observed = v
            .status
            .values()
            .filter(|(c, _)| c == component)
            .map(|(_, s)| s.status.observed_generation)
            .max();
        spec.max(observed).map_or(0, |g| g + 1)
    }

    fn current(&self, component: &str) -> Option<ControlEntry> {
        self.view
            .read()
            .expect("lab view lock")
            .control
            .get(component)
            .cloned()
    }
}

fn reader(env: &KafkaEnv) -> Result<StreamConsumer> {
    let c: StreamConsumer = env
        .consumer(None, true)?
        .set("fetch.max.bytes", "2097152")
        .set("max.partition.fetch.bytes", "524288")
        .set("queued.max.messages.kbytes", "4096")
        .create()
        .context("creating the lab reader")?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topics::CONTROL, 0, Offset::Beginning)?;
    tpl.add_partition_offset(topics::STATE, 0, Offset::Beginning)?;
    c.assign(&tpl).context("assigning the lab topics")?;
    Ok(c)
}

/// Read both topics from the beginning, then keep tailing them. The view is
/// `loaded` once both reached the end they had at start (or after a quiet 5 s:
/// read_committed stops before transaction markers).
pub fn spawn_reader(lab: Arc<Lab>, env: KafkaEnv) {
    tokio::spawn(async move {
        let consumer = loop {
            match reader(&env) {
                Ok(c) => break c,
                Err(e) => tracing::warn!(error = format!("{e:#}"), "lab reader not started yet"),
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        };
        let mut ends = BTreeMap::new();
        for topic in [topics::CONTROL, topics::STATE] {
            let high = tokio::task::block_in_place(|| {
                consumer.fetch_watermarks(topic, 0, Timeout::After(Duration::from_secs(30)))
            })
            .map(|(_, h)| h)
            .unwrap_or(0);
            ends.insert(topic, high);
        }
        tracing::info!(?ends, "lab reader: loading the control and state topics");
        let mut done: Vec<&str> = ends
            .iter()
            .filter(|(_, h)| **h == 0)
            .map(|(t, _)| *t)
            .collect();
        loop {
            if !lab.view.read().expect("lab view lock").loaded && done.len() == ends.len() {
                lab.view.write().expect("lab view lock").loaded = true;
                tracing::info!("lab reader: loaded");
            }
            let m = match tokio::time::timeout(Duration::from_secs(5), consumer.recv()).await {
                Err(_) => {
                    done = ends.keys().copied().collect();
                    continue;
                }
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "lab reader");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Ok(Ok(m)) => m,
            };
            let key = String::from_utf8_lossy(m.key().unwrap_or_default()).into_owned();
            let topic = m.topic();
            if topic == topics::CONTROL {
                lab.apply_control(
                    &key,
                    m.payload(),
                    header_generation(m.headers()),
                    m.offset(),
                );
            } else {
                lab.apply_state(&key, m.payload());
            }
            if let Some((t, high)) = ends.get_key_value(topic)
                && m.offset() + 1 >= *high
                && !done.contains(t)
            {
                done.push(t);
            }
        }
    });
}

// ---------------------------------------------------------------- read API

fn age_s(updated_at: &str) -> Option<f64> {
    let t = chrono::DateTime::parse_from_rfc3339(updated_at).ok()?;
    Some((chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_milliseconds() as f64 / 1000.0)
}

fn component_view(lab: &Lab, c: &Component) -> Value {
    let v = lab.view.read().expect("lab view lock");
    let control = v.control.get(c.name).cloned();
    let generation = control.as_ref().map(|e| e.generation);
    let (desired, desired_error) =
        match (c.desired)(control.as_ref().map_or(&json!({}), |e| &e.spec)) {
            Ok(d) => (Some(d), None),
            Err(e) => (None, Some(e)),
        };
    let instances: Vec<Value> = v
        .status
        .values()
        .filter(|(comp, _)| comp == c.name)
        .map(|(_, s)| {
            let mut i = serde_json::to_value(s).unwrap_or_default();
            i["age_s"] = json!(age_s(&s.updated_at));
            i["in_sync"] = json!(generation.is_none_or(|g| s.status.observed_generation == g));
            i
        })
        .collect();
    json!({
        "name": c.name,
        "title": c.title,
        "role": c.role,
        "schema": {"name": "control.v1", "def": c.schema_def},
        "defaults": c.defaults,
        "applies": c.applies,
        "disruptive": c.disruptive,
        "presets": c.presets,
        "control": control,
        "generation": generation,
        "desired": desired,
        "desired_error": desired_error,
        "instances": instances,
    })
}

/// `GET /api/lab`: every component's spec next to its status, and the platform's
/// read-only switches.
pub async fn overview(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let components: Vec<Value> = s
        .lab
        .components
        .iter()
        .map(|c| component_view(&s.lab, c))
        .collect();
    let loaded = s.lab.view.read().expect("lab view lock").loaded;
    Ok(Json(json!({
        "loaded": loaded,
        "components": components,
        "platform": platform(&s).await,
    })))
}

/// Cruise Control, Kafka Exporter and the metrics reporter, from the `Kafka` CR and
/// Prometheus. Switching Cruise Control rolls the shared brokers: an admin script.
async fn platform(s: &AppState) -> Value {
    let cr = s
        .kube
        .get(&format!(
            "/apis/kafka.strimzi.io/v1/namespaces/{}/kafkas/{}",
            s.kafka_namespace, s.kafka_cluster
        ))
        .await
        .unwrap_or_else(|e| {
            tracing::warn!(error = format!("{e:#}"), "reading the Kafka CR");
            None
        });
    let sel = s.metric_selector("");
    let (exporter, reporter, scrapes) = tokio::join!(
        s.prom.query_or_empty(format!("kafka_brokers{{{sel}}}")),
        s.prom
            .query_or_empty(format!("kafka_server_replicamanager_leadercount{{{sel}}}")),
        // The lab's consumers, through PodMonitor ex11-lab (K.4a).
        s.prom
            .query_or_empty(r#"up{job=~".*/ex11-lab"}"#.to_owned()),
    );
    let scrapes: Vec<Value> = scrapes
        .iter()
        .map(|x| json!({"pod": x.label("pod"), "up": x.value == 1.0}))
        .collect();
    json!({
        "kafka": cr.as_ref().and_then(|c| c.pointer("/metadata/name")).cloned(),
        "cruise_control": {
            "enabled": cr.as_ref().map(|c| c.pointer("/spec/cruiseControl").is_some()),
            "switch": "archistrate-platform: scripts/kafka/cruise-control.sh on|off (platform P9, Step K.6b); it rolls the shared brokers",
        },
        "kafka_exporter": {
            "configured": cr.as_ref().map(|c| c.pointer("/spec/kafkaExporter").is_some()),
            "series": exporter.len(),
        },
        "metrics_reporter": {
            "type": cr.as_ref().and_then(|c| c.pointer("/spec/kafka/metricsConfig/type")).cloned(),
            "brokers_reporting": reporter.len(),
        },
        "prometheus": s.prom.enabled(),
        "scrapes": scrapes,
    })
}

// ---------------------------------------------------------------- changes

#[derive(Debug, Deserialize)]
pub struct Patch {
    pub spec: Map<String, Value>,
    #[serde(default)]
    pub confirm: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Confirmation {
    #[serde(default)]
    pub confirm: Option<String>,
}

/// `current` with `patch` merged in (RFC 7396, top level: `null` removes a field).
pub fn merge(current: &Value, patch: &Map<String, Value>) -> Value {
    let mut out = current.as_object().cloned().unwrap_or_default();
    for (k, v) in patch {
        if v.is_null() {
            out.remove(k);
        } else {
            out.insert(k.clone(), v.clone());
        }
    }
    Value::Object(out)
}

/// The disruptive fields whose resolved value changes.
pub fn disruptive_changes(c: &Component, before: &Value, after: &Value) -> Vec<&'static str> {
    c.disruptive
        .iter()
        .copied()
        .filter(|f| before.get(f) != after.get(f))
        .collect()
}

/// Write the component's next spec (`None` = a tombstone) and report it for the audit.
async fn change(
    s: &AppState,
    component: &str,
    user: &str,
    confirm: Option<&str>,
    next: impl FnOnce(&Value) -> Value,
    reset: bool,
) -> Result<Done, ApiError> {
    let lab = &s.lab;
    let c = lab.component(component)?;
    let _guard = lab.write.lock().await;
    if !lab.view.read().expect("lab view lock").loaded {
        return Err(ApiError::Unavailable(
            "the console is still reading the control topic: try again in a few seconds".into(),
        ));
    }
    let current = lab.current(component);
    let current_spec = current.as_ref().map_or(json!({}), |e| e.spec.clone());
    let spec = if reset {
        json!({})
    } else {
        next(&current_spec)
    };
    let generation = lab.next_generation(component);
    let record = ControlRecord {
        component: component.to_owned(),
        kind: ControlKind::Spec,
        generation,
        updated_at: ex11_common::now(),
        updated_by: user.to_owned(),
        spec: spec.clone(),
    };
    let value = serde_json::to_value(&record).map_err(|e| ApiError::Upstream(e.into()))?;
    schemas::check(&lab.validator, &value).map_err(|e| {
        ApiError::BadRequest(format!("the spec doesn't match control.v1.json: {e}"))
    })?;
    let after = (c.desired)(&spec)
        .map_err(|e| ApiError::BadRequest(format!("{component} would reject it: {e}")))?;
    let before = (c.desired)(&current_spec).ok();
    let disrupted = before.as_ref().map_or_else(
        || c.disruptive.to_vec(),
        |b| disruptive_changes(c, b, &after),
    );
    if !disrupted.is_empty() && confirm != Some(component) {
        return Err(ApiError::BadRequest(format!(
            "changing {} disrupts the data (DESIGN §5.1): type {component:?} in `confirm` to confirm",
            disrupted.join(", ")
        )));
    }

    let payload = serde_json::to_vec(&value).map_err(|e| ApiError::Upstream(e.into()))?;
    let generation_text = generation.to_string();
    let mut rec = FutureRecord::to(topics::CONTROL).key(component);
    if reset {
        rec = rec.headers(OwnedHeaders::new().insert(Header {
            key: GENERATION_HEADER,
            value: Some(generation_text.as_bytes()),
        }));
    } else {
        rec = rec.payload(&payload);
    }
    let offset = s
        .auditor
        .producer()
        .send(rec, Duration::from_secs(15))
        .await
        .map_err(|(e, _)| {
            ApiError::Upstream(anyhow::anyhow!("writing to {}: {e}", topics::CONTROL))
        })?
        .offset;
    lab.apply_control(
        component,
        (!reset).then_some(&payload[..]),
        Some(generation),
        offset,
    );
    let pending: Vec<&str> = c
        .applies
        .iter()
        .filter(|(f, when)| {
            **when == NEXT_DAY && before.as_ref().and_then(|b| b.get(**f)) != after.get(**f)
        })
        .map(|(f, _)| *f)
        .collect();
    Ok(Done {
        before: Some(
            json!({"generation": current.as_ref().map(|e| e.generation), "spec": current_spec}),
        ),
        after: Some(json!({"generation": generation, "spec": spec, "reset": reset})),
        body: json!({
            "component": component,
            "generation": generation,
            "offset": offset,
            "reset": reset,
            "spec": spec,
            "desired": after,
            "disruptive": disrupted,
            "pending_until_next_day": pending,
        }),
    })
}

fn action(name: &'static str, component: &str, parameters: Value) -> Action {
    Action {
        name,
        target: format!("lab/{component}"),
        parameters,
    }
}

/// `PATCH /api/lab/{component}`: merge `spec` into the component's spec.
pub async fn update(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(component): Path<String>,
    Json(req): Json<Patch>,
) -> Result<Json<Value>, ApiError> {
    let act = action(
        "lab-update",
        &component,
        json!({"patch": req.spec, "confirmed": req.confirm.is_some()}),
    );
    let by = user.username.clone();
    audited(&s, &user, act, async {
        change(
            &s,
            &component,
            &by,
            req.confirm.as_deref(),
            |cur| merge(cur, &req.spec),
            false,
        )
        .await
    })
    .await
}

/// `POST /api/lab/{component}/presets/{preset}`: merge a named patch.
pub async fn preset(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path((component, preset)): Path<(String, String)>,
    Json(req): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    let act = action(
        "lab-preset",
        &component,
        json!({"preset": preset, "confirmed": req.confirm.is_some()}),
    );
    let by = user.username.clone();
    audited(&s, &user, act, async {
        let p = s
            .lab
            .component(&component)?
            .presets
            .iter()
            .find(|p| p.name == preset)
            .ok_or_else(|| ApiError::NotFound(format!("preset {preset} of {component}")))?;
        let patch = p.patch.as_object().cloned().unwrap_or_default();
        change(
            &s,
            &component,
            &by,
            req.confirm.as_deref(),
            |cur| merge(cur, &patch),
            false,
        )
        .await
    })
    .await
}

/// `DELETE /api/lab/{component}`: tombstone the spec, back to the Git defaults.
pub async fn reset(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(component): Path<String>,
    Json(req): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    let act = action(
        "lab-reset",
        &component,
        json!({"confirmed": req.confirm.is_some()}),
    );
    let by = user.username.clone();
    audited(&s, &user, act, async {
        change(
            &s,
            &component,
            &by,
            req.confirm.as_deref(),
            |_| json!({}),
            true,
        )
        .await
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market_sim() -> Component {
        components()
            .into_iter()
            .find(|c| c.name == "market-sim")
            .unwrap()
    }

    #[test]
    fn merge_sets_and_removes_overrides() {
        let cur = json!({"running": true, "rate": 400, "universe": 50});
        let patch = json!({"rate": 800, "universe": null, "speed": 30});
        assert_eq!(
            merge(&cur, patch.as_object().unwrap()),
            json!({"running": true, "rate": 800, "speed": 30})
        );
    }

    #[test]
    fn desired_uses_the_git_defaults_and_market_sims_rules() {
        let c = market_sim();
        let d = (c.desired)(&json!({"rate": 500})).unwrap();
        assert_eq!(d["rate"], 500.0);
        assert_eq!(d["universe"], c.defaults["universe"]);
        // Schema-valid on its own, but market-sim refuses acks=1 with idempotence.
        assert!(
            (c.desired)(&json!({"acks": "1"}))
                .unwrap_err()
                .contains("idempotence")
        );
        assert!((c.desired)(&json!({"acks": "1", "delivery": "at-least-once"})).is_ok());
    }

    #[test]
    fn only_disruptive_fields_need_a_confirmation() {
        let c = market_sim();
        let before = (c.desired)(&json!({})).unwrap();
        let live = (c.desired)(&json!({"rate": 900, "speed": 60, "running": false})).unwrap();
        assert!(disruptive_changes(&c, &before, &live).is_empty());
        let next_day = (c.desired)(&json!({"universe": 200, "seed": 7})).unwrap();
        assert_eq!(
            disruptive_changes(&c, &before, &next_day),
            ["universe", "seed"]
        );
        // Setting a field to its default value changes nothing.
        let same = (c.desired)(&json!({"universe": c.defaults["universe"]})).unwrap();
        assert!(disruptive_changes(&c, &before, &same).is_empty());
    }

    #[test]
    fn presets_are_valid_specs() {
        let v = schemas::validator("control.v1").unwrap();
        for c in components() {
            for p in &c.presets {
                let spec = merge(&json!({"running": true}), p.patch.as_object().unwrap());
                let rec = json!({"component": c.name, "kind": "spec", "generation": 1,
                    "updated_at": "2026-12-21T17:00:00.000000Z", "updated_by": "test", "spec": spec});
                schemas::check(&v, &rec)
                    .unwrap_or_else(|e| panic!("{} preset {}: {e}", c.name, p.name));
                (c.desired)(&spec).unwrap_or_else(|e| panic!("{} preset {}: {e}", c.name, p.name));
            }
            // The Git defaults are a valid spec of the component's own schema.
            let rec = json!({"component": c.name, "kind": "spec", "generation": 1,
                "updated_at": "2026-12-21T17:00:00.000000Z", "updated_by": "test", "spec": c.defaults});
            schemas::check(&v, &rec).unwrap_or_else(|e| panic!("{} defaults: {e}", c.name));
        }
    }

    #[test]
    fn consumers_resolve_with_their_own_rules() {
        let sink = components()
            .into_iter()
            .find(|c| c.name == "lake-sink")
            .unwrap();
        let d = (sink.desired)(&json!({"running": false, "rotate_s": 20})).unwrap();
        assert_eq!(
            (d["running"].clone(), d["rotate_s"].clone()),
            (json!(false), json!(20))
        );
        assert_eq!(d["max_records"], sink.defaults["max_records"]);
        let before = (sink.desired)(&json!({})).unwrap();
        assert!(
            disruptive_changes(
                &sink,
                &before,
                &(sink.desired)(&json!({"running": false})).unwrap()
            )
            .is_empty()
        );
        assert_eq!(disruptive_changes(&sink, &before, &d), ["rotate_s"]);
        let auditor = components()
            .into_iter()
            .find(|c| c.name == "auditor")
            .unwrap();
        let d = (auditor.desired)(&json!({"reset_view": "2026-12-21T17:00:00.000000Z"})).unwrap();
        assert_eq!(d["running"], json!(true));
    }

    #[test]
    fn generations_survive_a_tombstone_and_follow_observed_ones() {
        let lab = Lab::new().unwrap();
        assert_eq!(lab.next_generation("market-sim"), 0);
        let rec = |g: u64| {
            serde_json::to_vec(&json!({"component": "market-sim", "kind": "spec", "generation": g,
                "updated_at": "2026-12-21T17:00:00.000000Z", "updated_by": "t", "spec": {"rate": 300}}))
            .unwrap()
        };
        lab.apply_control("market-sim", Some(&rec(4)), None, 10);
        assert_eq!(lab.next_generation("market-sim"), 5);
        lab.apply_control("market-sim", None, Some(5), 11);
        let e = lab.current("market-sim").unwrap();
        assert!(e.reset && e.generation == 5 && e.spec == json!({}));
        assert_eq!(lab.next_generation("market-sim"), 6);
        // An older record delivered late by the tail doesn't replace a newer one.
        lab.apply_control("market-sim", Some(&rec(4)), None, 10);
        assert_eq!(lab.current("market-sim").unwrap().generation, 5);
        // Compaction dropped the tombstone: the instances' observed generation still counts.
        lab.view.write().unwrap().control.clear();
        let status = json!({"component": "market-sim", "instance": "market-sim-0",
            "updated_at": "2026-12-21T17:00:01.000000Z", "kind": "status",
            "observed_generation": 5, "phase": "running", "effective": {}});
        lab.apply_state(
            "market-sim/market-sim-0",
            Some(&serde_json::to_vec(&status).unwrap()),
        );
        assert_eq!(lab.next_generation("market-sim"), 6);
        lab.apply_state("market-sim/market-sim-0", None);
        assert_eq!(lab.next_generation("market-sim"), 0);
    }
}
