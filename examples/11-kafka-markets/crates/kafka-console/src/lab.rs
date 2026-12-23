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
//!   default), its generation in the `ex11_generation` header;
//! * `PATCH`/`DELETE /api/lab/{component}/instances/{n}`: one instance's
//!   overrides (key `<component>/<n>`; the lab consumers, K.4b);
//! * `POST /api/lab/runs`, `DELETE /api/lab/runs/{id}`: start or cancel a
//!   bounded run of market-sim (key `market-sim/run/<id>`, K.4b).
//!
//! A component with instance keys has one generation sequence over all its
//! keys: an instance applies the maximum of the shared and its own key's.
//! The BFF also keeps the recent timeline (`ex11.lab.events.v1`) for the
//! Timeline panel and the evidence of a group (K.4b, DESIGN §7.5).
//!
//! A record is checked against `control.v1.json` and by the component's own rules
//! (for `market-sim`, the `Knobs::apply` it runs itself) before it is written.
//! Changes that disrupt the data need a typed confirmation (the component's name).
//! Each component adds its entry to [`components`] in the step that builds it.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Json;
use axum::extract::{Path, Query, State};
use ex11_common::control::{
    AuditorKnobs, AuditorSpec, ChSinkKnobs, ChSinkSpec, ControlKind, ControlRecord,
    GENERATION_HEADER, LabConsumerKnobs, LabConsumerSpec, LakeSinkKnobs, LakeSinkSpec,
    MarketSimSpec, RunSpec, RunState, SparkBarsKnobs, SparkBarsSpec, StateBody, StateRecord,
    Status, header_generation, keys,
};
use ex11_common::events::LabEvent;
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
pub const NEXT_START: &str = "next start (or restart now)";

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
    /// `producer`, `consumer`, `consumers` or `spark`: the panel it gets.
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
    /// Instances that take their own overrides (key `<component>/<n>`, n < this); 0 = none.
    pub instances: u32,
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

fn ch_sink_desired(spec: &Value) -> Result<Value, String> {
    let spec: ChSinkSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = ChSinkKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

fn lab_consumer_desired(spec: &Value) -> Result<Value, String> {
    let spec: LabConsumerSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = LabConsumerKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

/// The lab consumers' StatefulSet replicas (DESIGN §7.5).
pub const LAB_CONSUMERS: u32 = 8;

fn auditor_desired(spec: &Value) -> Result<Value, String> {
    let spec: AuditorSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = AuditorKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

fn spark_bars_desired(spec: &Value) -> Result<Value, String> {
    let spec: SparkBarsSpec = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    let knobs = SparkBarsKnobs::default().apply(&spec)?;
    serde_json::to_value(knobs).map_err(|e| e.to_string())
}

/// Runs only with the platform's ClickHouse tier.
const CH_SINK: &str = "ch-sink";

/// The lab's components (K.3b: the producer; K.4a: lake-sink and the auditor; K.4b: the lab consumers; K.5a: the Spark bars stream; K.7a: ch-sink).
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
                Preset {
                    name: "g1-hot-key",
                    description: "half of all events on one security: its partition gets hot (G1)",
                    patch: json!({"skew": {"mode": "hot-key", "hot_share": 0.5}}),
                },
                Preset {
                    name: "g7-null-keys",
                    description: "no keys: a security spreads over every partition and loses its order (G7)",
                    patch: json!({"key_mode": "none"}),
                },
                Preset {
                    name: "b6-no-linger",
                    description: "linger.ms 0: a request per record, hardly compressed (B6)",
                    patch: json!({"linger_ms": 0}),
                },
                Preset {
                    name: "d4-transactional",
                    description: "each step and its checkpoint in one transaction (D4)",
                    patch: json!({"delivery": "transactional", "acks": null}),
                },
                Preset {
                    name: "s1-late-events",
                    description: "10% of the events up to 600 simulated s late: behind Spark's watermark (S1)",
                    patch: json!({"late_pct": 10, "late_max_s": 600}),
                },
                Preset {
                    name: "calm",
                    description: "every experiment's setting back to the Git default",
                    patch: json!({"rate": null, "linger_ms": null, "delivery": null, "acks": null,
                                  "partitioner": null, "key_mode": null, "skew": null, "late_pct": null,
                                  "late_max_s": null, "ooo_pct": null, "poison_pct": null}),
                },
            ],
            desired: market_sim_desired,
            instances: 0,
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
            instances: 0,
        },
        Component {
            name: CH_SINK,
            title: "Consumer: ch-sink",
            role: "consumer",
            schema_def: "ch_sink_spec",
            defaults: serde_json::to_value(ChSinkKnobs::default()).unwrap_or_default(),
            applies: BTreeMap::from([
                ("max_records", NEXT_BATCH),
                ("rotate_s", NEXT_BATCH),
                ("group_protocol", REBUILDS),
                ("assignor", REBUILDS),
            ]),
            // As for lake-sink: a replay across the change cuts other batches, whose tokens
            // ClickHouse doesn't know, so their rows are inserted twice.
            disruptive: &["max_records", "rotate_s"],
            presets: vec![
                Preset {
                    name: "default",
                    description: "batch and insert settings back to the Git defaults",
                    patch: json!({"max_records": null, "rotate_s": null,
                                  "insert_delay_ms": null, "insert_queue": null}),
                },
                Preset {
                    name: "slow-database",
                    description: "5 s per INSERT and a queue of 2: backpressure pauses the sink",
                    patch: json!({"insert_delay_ms": 5000, "insert_queue": 2}),
                },
            ],
            desired: ch_sink_desired,
            instances: 0,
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
            instances: 0,
        },
        Component {
            name: "lab-consumer",
            title: "Lab consumers",
            role: "consumers",
            schema_def: "lab_consumer_spec",
            defaults: serde_json::to_value(LabConsumerKnobs::default()).unwrap_or_default(),
            applies: [
                "topic",
                "group",
                "commit",
                "auto_commit_ms",
                "group_protocol",
                "assignor",
                "static_membership",
                "session_timeout_ms",
                "max_poll_interval_ms",
            ]
            .into_iter()
            .map(|f| (f, REBUILDS))
            .chain([("crash_after", "once per change, records since joining")])
            .collect(),
            // The experiments are the point: stopping, crashing and slowing need no typed confirmation.
            disruptive: &[],
            presets: vec![
                Preset {
                    name: "default",
                    description: "every shared setting back to the Git defaults",
                    patch: json!({"topic": null, "group": null, "processing_delay_ms": null, "commit": null,
                                  "auto_commit_ms": null, "group_protocol": null, "assignor": null,
                                  "static_membership": null, "session_timeout_ms": null,
                                  "max_poll_interval_ms": null, "max_poll_records": null,
                                  "crash_after": null}),
                },
                Preset {
                    name: "b7-evicted",
                    description: "500 records of 20 ms between polls against max.poll.interval.ms 6 s: evicted, again and again (B7)",
                    patch: json!({"processing_delay_ms": 20, "max_poll_records": 500, "commit": "after",
                                  "group_protocol": "classic", "session_timeout_ms": 6000,
                                  "max_poll_interval_ms": 6000}),
                },
                Preset {
                    name: "g3-eager",
                    description: "the range assignor: every rebalance revokes every partition first (G3)",
                    patch: json!({"group_protocol": "classic", "assignor": "range"}),
                },
                Preset {
                    name: "g3-kip848",
                    description: "the consumer protocol: the broker moves only the partitions that move (G3)",
                    patch: json!({"group_protocol": "consumer"}),
                },
                Preset {
                    name: "g6",
                    description: "G6's consumers: cooperative-sticky, auto-commit every 5 s, 2 ms per record (~500/s each)",
                    patch: json!({"processing_delay_ms": 2, "commit": "auto", "auto_commit_ms": 5000,
                                  "group_protocol": "classic", "assignor": "cooperative-sticky",
                                  "static_membership": false, "crash_after": null}),
                },
            ],
            desired: lab_consumer_desired,
            instances: LAB_CONSUMERS,
        },
        Component {
            name: crate::spark::COMPONENT,
            title: "Spark: bars stream",
            role: "spark",
            schema_def: "spark_bars_spec",
            defaults: serde_json::to_value(SparkBarsKnobs::default()).unwrap_or_default(),
            // The console creates the SparkApplication from the spec: every field waits for a start.
            applies: [
                "max_offsets_per_trigger",
                "trigger_s",
                "watermark_s",
                "starting_offsets",
                "starting_timestamp",
                "checkpoint",
                "spread",
                "quote_lookback_s",
            ]
            .into_iter()
            .map(|f| (f, NEXT_START))
            .collect(),
            // A new checkpoint replays from starting_offsets: a gap (latest) or duplicate bars (earliest), R2.
            disruptive: &["checkpoint"],
            presets: vec![
                Preset {
                    name: "default",
                    description: "every setting back to the Git defaults (checkpoint main)",
                    patch: json!({"max_offsets_per_trigger": null, "trigger_s": null,
                                  "watermark_s": null, "starting_offsets": null,
                                  "starting_timestamp": null, "checkpoint": null,
                                  "spread": null, "quote_lookback_s": null}),
                },
                Preset {
                    name: "small-batches",
                    description: "at most 500 records per micro-batch, every 5 s: maxOffsetsPerTrigger bounds a catch-up (B5)",
                    patch: json!({"max_offsets_per_trigger": 500, "trigger_s": 5}),
                },
            ],
            desired: spark_bars_desired,
            instances: 0,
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

/// A bounded run of market-sim: its control record and its progress.
#[derive(Debug, Clone, Serialize)]
pub struct RunEntry {
    pub id: String,
    /// The run's control record; `reset` once a tombstone removed it (a cancel).
    pub control: Option<ControlEntry>,
    pub state: Option<RunState>,
    pub state_updated_at: Option<String>,
}

#[derive(Debug, Default)]
struct View {
    loaded: bool,
    /// component → its spec record.
    control: BTreeMap<String, ControlEntry>,
    /// `<component>/<n>` → an instance's overrides.
    instances: BTreeMap<String, ControlEntry>,
    /// run id → market-sim's run.
    runs: BTreeMap<String, RunEntry>,
    /// state key `<component>/<instance>` → (component, status).
    status: BTreeMap<String, (String, InstanceStatus)>,
}

/// How many timeline events the BFF keeps (the Timeline panel and a group's evidence).
pub const TIMELINE_MAX: usize = 20_000;

#[derive(Debug, Default)]
pub struct Timeline {
    pub events: VecDeque<LabEvent>,
    /// The time of the newest event dropped from the front: evidence of a group
    /// that started before it is incomplete.
    pub dropped_until: Option<String>,
}

impl Timeline {
    fn push(&mut self, e: LabEvent) {
        if self.events.len() >= TIMELINE_MAX
            && let Some(old) = self.events.pop_front()
        {
            self.dropped_until = Some(old.at);
        }
        self.events.push_back(e);
    }
}

pub struct Lab {
    pub components: Vec<Component>,
    view: RwLock<View>,
    pub timeline: RwLock<Timeline>,
    /// One change at a time: the next generation is read and written under it.
    write: tokio::sync::Mutex<()>,
    validator: schemas::Validator,
}

impl Lab {
    pub fn new(clickhouse: bool) -> Result<Self> {
        let mut components = components();
        components.retain(|c| clickhouse || c.name != CH_SINK);
        Ok(Self {
            components,
            view: RwLock::default(),
            timeline: RwLock::default(),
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
        let run = keys::run_id("market-sim", key).map(str::to_owned);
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
                Ok(r) if r.kind == ControlKind::Spec || run.is_some() => ControlEntry {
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
        let newer = |old: Option<&ControlEntry>| old.is_none_or(|e| e.offset <= offset);
        if let Some(id) = run {
            let r = v.runs.entry(id.clone()).or_insert_with(|| RunEntry {
                id,
                control: None,
                state: None,
                state_updated_at: None,
            });
            if newer(r.control.as_ref()) {
                r.control = Some(entry);
            }
        } else if key.contains('/') {
            let ok = self.components.iter().any(|c| {
                c.instances > 0
                    && keys::instance_ordinal(c.name, key).is_some_and(|n| n < c.instances)
            });
            if ok && newer(v.instances.get(key)) {
                v.instances.insert(key.to_owned(), entry);
            }
        } else if newer(v.control.get(key)) {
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
            Some(StateRecord {
                updated_at,
                body: StateBody::Run(run),
                ..
            }) => {
                let id = run.run_id.clone();
                let r = v.runs.entry(id.clone()).or_insert_with(|| RunEntry {
                    id,
                    control: None,
                    state: None,
                    state_updated_at: None,
                });
                r.state = Some(run);
                r.state_updated_at = Some(updated_at);
            }
            // A day record has its own key; a tombstone removes a status.
            Some(_) => {}
            None => {
                v.status.remove(key);
            }
        }
    }

    /// The next generation of a component's keys: above its spec record, its
    /// instances' records and every generation an instance reports, so it keeps
    /// increasing after compaction drops an old tombstone, and an instance's
    /// maximum of the shared and its own key always moves.
    fn next_generation(&self, component: &str) -> u64 {
        let v = self.view.read().expect("lab view lock");
        let spec = v.control.get(component).map(|e| e.generation);
        let instances = v
            .instances
            .iter()
            .filter(|(k, _)| keys::instance_ordinal(component, k).is_some())
            .map(|(_, e)| e.generation)
            .max();
        // A lab consumer's crash marker counts too: a new change must never reuse its number.
        let observed = v
            .status
            .values()
            .filter(|(c, _)| c == component)
            .map(|(_, s)| {
                s.status
                    .observed_generation
                    .max(s.status.crashed_generation.unwrap_or(0))
            })
            .max();
        spec.max(instances).max(observed).map_or(0, |g| g + 1)
    }

    /// A run key's next generation (a run counts on its own key; market-sim
    /// starts a known run again only at a new generation).
    fn next_run_generation(&self, id: &str) -> u64 {
        let v = self.view.read().expect("lab view lock");
        let r = v.runs.get(id);
        let spec = r.and_then(|r| r.control.as_ref()).map(|e| e.generation);
        let ran = r
            .and_then(|r| r.state.as_ref())
            .and_then(|s| s.message.as_deref())
            .and_then(|m| {
                m.split_whitespace()
                    .find_map(|w| w.strip_prefix("generation=")?.parse::<u64>().ok())
            });
        spec.max(ran).map_or(0, |g| g + 1)
    }

    fn current(&self, component: &str) -> Option<ControlEntry> {
        self.current_key(component)
    }

    fn current_key(&self, key: &str) -> Option<ControlEntry> {
        let v = self.view.read().expect("lab view lock");
        if key.contains('/') {
            v.instances.get(key).cloned()
        } else {
            v.control.get(key).cloned()
        }
    }

    fn loaded(&self) -> bool {
        self.view.read().expect("lab view lock").loaded
    }

    /// 503 until the control topic has been read to its end.
    pub fn ensure_loaded(&self) -> Result<(), ApiError> {
        if self.loaded() {
            Ok(())
        } else {
            Err(ApiError::Unavailable(
                "the console is still reading the control topic: try again in a few seconds".into(),
            ))
        }
    }

    /// A component's current spec and its generation (0 and `{}` before its first record).
    /// The component's spec and its generation; none before its first control record
    /// (the Git defaults), which isn't the generation 0 of that first record.
    pub fn spec_of(&self, component: &str) -> Result<(Option<u64>, Value), ApiError> {
        self.component(component)?;
        Ok(self
            .current(component)
            .map_or((None, json!({})), |e| (Some(e.generation), e.spec)))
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
    // The recent timeline only: the Timeline panel and the evidence of recent groups.
    tpl.add_partition_offset(topics::EVENTS, 0, Offset::OffsetTail(TIMELINE_MAX as i64))?;
    c.assign(&tpl).context("assigning the lab topics")?;
    Ok(c)
}

/// Read the control and state topics from the beginning and the timeline's
/// last [`TIMELINE_MAX`] events, then keep tailing them. The view is `loaded`
/// once control and state reached the end they had at start (or after a quiet
/// 5 s: read_committed stops before transaction markers).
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
            if topic == topics::EVENTS {
                if let Some(e) = m
                    .payload()
                    .and_then(|p| serde_json::from_slice::<LabEvent>(p).ok())
                {
                    lab.timeline.write().expect("timeline lock").push(e);
                }
                continue;
            }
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

/// `shared` with an instance's `overrides` on top (top-level fields, as the instances merge them).
pub fn overlay(shared: &Value, overrides: &Value) -> Value {
    merge(shared, overrides.as_object().unwrap_or(&Map::new()))
}

fn component_view(lab: &Lab, c: &Component) -> Value {
    let v = lab.view.read().expect("lab view lock");
    let control = v.control.get(c.name).cloned();
    let generation = control.as_ref().map(|e| e.generation);
    let shared_spec = control.as_ref().map_or(json!({}), |e| e.spec.clone());
    let (desired, desired_error) = match (c.desired)(&shared_spec) {
        Ok(d) => (Some(d), None),
        Err(e) => (None, Some(e)),
    };
    // Instance keys `<component>/<n>`: their overrides, resolved over the shared spec.
    let overrides: BTreeMap<u32, ControlEntry> = v
        .instances
        .iter()
        .filter_map(|(k, e)| Some((keys::instance_ordinal(c.name, k)?, e.clone())))
        .collect();
    let instances: Vec<Value> = v
        .status
        .values()
        .filter(|(comp, _)| comp == c.name)
        .map(|(_, s)| {
            let mut i = serde_json::to_value(s).unwrap_or_default();
            i["age_s"] = json!(age_s(&s.updated_at));
            let ordinal = (c.instances > 0)
                .then(|| s.instance.rsplit('-').next()?.parse::<u32>().ok())
                .flatten();
            let own = ordinal.and_then(|n| overrides.get(&n));
            let expected = generation.max(own.map(|e| e.generation));
            i["in_sync"] = json!(expected.is_none_or(|g| s.status.observed_generation == g));
            if let Some(n) = ordinal {
                i["ordinal"] = json!(n);
                i["generation"] = json!(expected);
                i["overrides"] = json!(own);
                match (c.desired)(&overlay(
                    &shared_spec,
                    &own.map_or(json!({}), |e| e.spec.clone()),
                )) {
                    Ok(d) => i["desired"] = d,
                    Err(e) => i["desired_error"] = json!(e),
                }
            }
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
        "instance_count": c.instances,
        "overrides": overrides,
    })
}

/// market-sim's bounded runs, the newest first (at most 20).
fn runs_view(lab: &Lab) -> Vec<RunEntry> {
    let v = lab.view.read().expect("lab view lock");
    let mut runs: Vec<RunEntry> = v.runs.values().cloned().collect();
    let started = |r: &RunEntry| {
        r.state
            .as_ref()
            .map(|s| s.started_at.clone())
            .or_else(|| r.control.as_ref().and_then(|c| c.updated_at.clone()))
            .unwrap_or_default()
    };
    runs.sort_by_key(|r| std::cmp::Reverse(started(r)));
    runs.truncate(20);
    runs
}

/// `GET /api/lab`: every component's spec next to its status, and the platform's
/// read-only switches.
pub async fn overview(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let mut components: Vec<Value> = s
        .lab
        .components
        .iter()
        .map(|c| component_view(&s.lab, c))
        .collect();
    // The bars stream's status is its SparkApplication and driver, not a status record.
    for c in components.iter_mut().filter(|c| c["role"] == "spark") {
        let generation = c["generation"].as_u64();
        c["spark"] = crate::spark::status(&s, generation).await;
    }
    let loaded = s.lab.loaded();
    Ok(Json(json!({
        "loaded": loaded,
        "components": components,
        "runs": runs_view(&s.lab),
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

/// Write the component's next spec (`reset` = a tombstone) and report it for the audit.
async fn change(
    s: &AppState,
    component: &str,
    user: &str,
    confirm: Option<&str>,
    next: impl FnOnce(&Value) -> Value,
    reset: bool,
) -> Result<Done, ApiError> {
    write_spec(s, component, None, user, confirm, next, reset).await
}

/// Write the next spec of a component's key, or of one instance's overrides
/// (`ordinal`), and report it for the audit. The generation is the component's next.
async fn write_spec(
    s: &AppState,
    component: &str,
    ordinal: Option<u32>,
    user: &str,
    confirm: Option<&str>,
    next: impl FnOnce(&Value) -> Value,
    reset: bool,
) -> Result<Done, ApiError> {
    let lab = &s.lab;
    let c = lab.component(component)?;
    let key = match ordinal {
        None => keys::spec(component),
        Some(n) if n < c.instances => keys::instance(component, n),
        Some(n) => {
            return Err(ApiError::NotFound(format!(
                "instance {n} of {component} ({} instances)",
                c.instances
            )));
        }
    };
    let _guard = lab.write.lock().await;
    if !lab.loaded() {
        return Err(ApiError::Unavailable(
            "the console is still reading the control topic: try again in a few seconds".into(),
        ));
    }
    let current = lab.current_key(&key);
    let current_spec = current.as_ref().map_or(json!({}), |e| e.spec.clone());
    let spec = if reset {
        json!({})
    } else {
        next(&current_spec)
    };
    // An instance's overrides resolve over the shared spec.
    let shared = match ordinal {
        Some(_) => lab.current(component).map_or(json!({}), |e| e.spec),
        None => json!({}),
    };
    let resolve = |own: &Value| (c.desired)(&overlay(&shared, own));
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
    let after = resolve(&spec)
        .map_err(|e| ApiError::BadRequest(format!("{component} would reject it: {e}")))?;
    let before = resolve(&current_spec).ok();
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
    let offset = write_control(s, &key, (!reset).then_some(&payload[..]), generation).await?;
    lab.apply_control(
        &key,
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
    mark(
        s,
        user,
        if reset { "lab-reset" } else { "lab-update" },
        &format!("lab/{key}"),
        json!({"generation": generation, "spec": spec}),
    )
    .await;
    Ok(Done {
        before: Some(
            json!({"generation": current.as_ref().map(|e| e.generation), "spec": current_spec}),
        ),
        after: Some(json!({"generation": generation, "spec": spec, "reset": reset})),
        body: json!({
            "component": component,
            "key": key,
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

/// Write a control record (`None` = a tombstone, its generation in the header); its offset.
async fn write_control(
    s: &AppState,
    key: &str,
    payload: Option<&[u8]>,
    generation: u64,
) -> Result<i64, ApiError> {
    let generation_text = generation.to_string();
    let mut rec = FutureRecord::to(topics::CONTROL).key(key);
    match payload {
        Some(p) => rec = rec.payload(p),
        None => {
            rec = rec.headers(OwnedHeaders::new().insert(Header {
                key: GENERATION_HEADER,
                value: Some(generation_text.as_bytes()),
            }));
        }
    }
    Ok(s.auditor
        .producer()
        .send(rec, Duration::from_secs(15))
        .await
        .map_err(|(e, _)| {
            ApiError::Upstream(anyhow::anyhow!("writing to {}: {e}", topics::CONTROL))
        })?
        .offset)
}

/// A Lab action on the timeline (DESIGN §5.1: the Timeline marks them). Best effort.
pub(crate) async fn mark(s: &AppState, user: &str, action: &str, target: &str, details: Value) {
    let mut details = details;
    details["action"] = json!(action);
    details["target"] = json!(target);
    if let Err(e) = timeline_event(s, user, "lab-action", details).await {
        tracing::warn!(error = e.message(), action, "timeline marker failed");
    }
}

async fn timeline_event(
    s: &AppState,
    user: &str,
    kind: &str,
    details: Value,
) -> Result<(), ApiError> {
    let e = LabEvent {
        component: "kafka-console".into(),
        instance: user.to_owned(),
        at: ex11_common::now(),
        kind: kind.into(),
        sim_time: None,
        details,
    };
    let payload = serde_json::to_vec(&e).expect("serialisable");
    let rec = FutureRecord::to(topics::EVENTS)
        .key("kafka-console")
        .payload(&payload);
    s.auditor
        .producer()
        .send(rec, Duration::from_secs(15))
        .await
        .map_err(|(e, _)| {
            ApiError::Upstream(anyhow::anyhow!("writing to {}: {e}", topics::EVENTS))
        })?;
    Ok(())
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

// ---------------------------------------------------------------- instances (K.4b)

/// `PATCH /api/lab/{component}/instances/{n}`: merge `spec` into instance n's overrides.
pub async fn instance_update(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path((component, n)): Path<(String, u32)>,
    Json(req): Json<Patch>,
) -> Result<Json<Value>, ApiError> {
    let act = Action {
        name: "lab-update",
        target: format!("lab/{component}/{n}"),
        parameters: json!({"patch": req.spec, "confirmed": req.confirm.is_some()}),
    };
    let by = user.username.clone();
    audited(&s, &user, act, async {
        write_spec(
            &s,
            &component,
            Some(n),
            &by,
            req.confirm.as_deref(),
            |cur| merge(cur, &req.spec),
            false,
        )
        .await
    })
    .await
}

/// `DELETE /api/lab/{component}/instances/{n}`: tombstone instance n's overrides (the shared spec applies).
pub async fn instance_reset(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path((component, n)): Path<(String, u32)>,
    Json(req): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    let act = Action {
        name: "lab-reset",
        target: format!("lab/{component}/{n}"),
        parameters: json!({"confirmed": req.confirm.is_some()}),
    };
    let by = user.username.clone();
    audited(&s, &user, act, async {
        write_spec(
            &s,
            &component,
            Some(n),
            &by,
            req.confirm.as_deref(),
            |_| json!({}),
            true,
        )
        .await
    })
    .await
}

// ---------------------------------------------------------------- bounded runs (K.4b)

#[derive(Debug, Deserialize)]
pub struct RunRequest {
    /// Default: `r<UTC>` (e.g. `r20261221t180000z`).
    #[serde(default)]
    pub id: Option<String>,
    /// A `market_sim_run` of control.v1.json.
    pub spec: Value,
}

/// state.v1's run id: lower-case letters, digits, `.`, `_`, `-`, up to 63.
pub fn run_id_ok(id: &str) -> bool {
    id.len() <= 63
        && id.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c))
}

fn run_ended(r: &RunEntry) -> bool {
    use ex11_common::control::Phase;
    r.control.as_ref().is_none_or(|c| c.reset)
        || r.state.as_ref().is_some_and(|s| {
            matches!(s.phase, Phase::Done | Phase::Failed | Phase::Cancelled)
                && r.control.as_ref().is_some_and(|c| {
                    s.message
                        .as_deref()
                        .is_some_and(|m| m.contains(&format!("generation={}", c.generation)))
                })
        })
}

/// `POST /api/lab/runs`: publish exactly `count` deterministic events into
/// `target` (market-sim's bounded run, DESIGN §3.1). The target must exist: a
/// scratch topic is created first (`POST /api/topics`).
pub async fn run_start(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<RunRequest>,
) -> Result<Json<Value>, ApiError> {
    let id = req.id.clone().unwrap_or_else(|| {
        format!(
            "r{}",
            chrono::Utc::now()
                .format("%Y%m%dt%H%M%Sz")
                .to_string()
                .to_lowercase()
        )
    });
    let key = keys::run("market-sim", &id);
    let act = Action {
        name: "lab-run",
        target: format!("lab/{key}"),
        parameters: json!({"spec": req.spec}),
    };
    let by = user.username.clone();
    audited(&s, &user, act, async {
        if !run_id_ok(&id) {
            return Err(ApiError::BadRequest(format!(
                "run id {id:?}: 1-63 lower-case letters, digits, '.', '_' or '-'"
            )));
        }
        let lab = &s.lab;
        let _guard = lab.write.lock().await;
        if !lab.loaded() {
            return Err(ApiError::Unavailable(
                "the console is still reading the control topic: try again in a few seconds".into(),
            ));
        }
        if let Some(r) = lab.view.read().expect("lab view lock").runs.get(&id)
            && !run_ended(r)
        {
            return Err(ApiError::Conflict(format!(
                "run {id} hasn't ended: cancel it first (DELETE /api/lab/runs/{id})"
            )));
        }
        let spec: RunSpec = serde_json::from_value(req.spec.clone())
            .map_err(|e| ApiError::BadRequest(format!("not a run spec: {e}")))?;
        if !topics::is_run_target(&spec.target) {
            return Err(ApiError::BadRequest(format!(
                "target {} is not an ex11.markets.* or ex11.scratch.* topic",
                spec.target
            )));
        }
        if s.kafka.topic(&spec.target).await?.is_none() {
            return Err(ApiError::NotFound(format!(
                "topic {}: create it first (a scratch topic: POST /api/topics)",
                spec.target
            )));
        }
        let generation = lab.next_run_generation(&id);
        let record = ControlRecord {
            component: "market-sim".into(),
            kind: ControlKind::Run,
            generation,
            updated_at: ex11_common::now(),
            updated_by: by.clone(),
            spec: req.spec.clone(),
        };
        let value = serde_json::to_value(&record).map_err(|e| ApiError::Upstream(e.into()))?;
        schemas::check(&lab.validator, &value).map_err(|e| {
            ApiError::BadRequest(format!("the run doesn't match control.v1.json: {e}"))
        })?;
        let payload = serde_json::to_vec(&value).map_err(|e| ApiError::Upstream(e.into()))?;
        let offset = write_control(&s, &key, Some(&payload), generation).await?;
        lab.apply_control(&key, Some(&payload), Some(generation), offset);
        mark(
            &s,
            &by,
            "lab-run",
            &format!("lab/{key}"),
            json!({"generation": generation, "spec": req.spec}),
        )
        .await;
        Ok(Done {
            before: None,
            after: Some(json!({"generation": generation, "spec": req.spec})),
            body: json!({"id": id, "key": key, "generation": generation, "offset": offset, "spec": req.spec}),
        })
    })
    .await
}

/// `DELETE /api/lab/runs/{id}`: a tombstone; market-sim cancels the run.
pub async fn run_cancel(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let key = keys::run("market-sim", &id);
    let act = Action {
        name: "lab-run-cancel",
        target: format!("lab/{key}"),
        parameters: json!({}),
    };
    let by = user.username.clone();
    audited(&s, &user, act, async {
        let lab = &s.lab;
        let _guard = lab.write.lock().await;
        let before = lab
            .view
            .read()
            .expect("lab view lock")
            .runs
            .get(&id)
            .and_then(|r| r.control.clone())
            .filter(|c| !c.reset)
            .ok_or_else(|| ApiError::NotFound(format!("run {id}")))?;
        let generation = lab.next_run_generation(&id);
        let offset = write_control(&s, &key, None, generation).await?;
        lab.apply_control(&key, None, Some(generation), offset);
        mark(&s, &by, "lab-run-cancel", &format!("lab/{key}"), json!({"generation": generation})).await;
        Ok(Done {
            before: Some(json!({"generation": before.generation, "spec": before.spec})),
            after: Some(json!({"generation": generation, "reset": true})),
            body: json!({"id": id, "key": key, "generation": generation, "offset": offset, "reset": true}),
        })
    })
    .await
}

// ---------------------------------------------------------------- timeline and evidence (K.4b)

fn default_limit() -> usize {
    500
}

#[derive(Debug, Deserialize)]
pub struct TimelineQuery {
    /// A consumer group: its events plus the Lab's actions and markers.
    pub group: Option<String>,
    pub instance: Option<String>,
    pub component: Option<String>,
    /// Comma-separated kinds.
    pub kind: Option<String>,
    /// RFC 3339 (the payloads' format): events at or after it.
    pub since: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn group_of(e: &LabEvent) -> Option<&str> {
    e.details.get("group").and_then(Value::as_str)
}

fn is_mark(e: &LabEvent) -> bool {
    matches!(e.kind.as_str(), "lab-action" | "marker")
}

/// `GET /api/lab/timeline`: the recent timeline, filtered, oldest first (the
/// last `limit` matches), and the lab consumers' groups seen in it.
pub async fn timeline(
    _: Viewer,
    State(s): State<Shared>,
    Query(q): Query<TimelineQuery>,
) -> Result<Json<Value>, ApiError> {
    let kinds: Option<Vec<&str>> = q.kind.as_deref().map(|k| k.split(',').collect());
    let t = s.lab.timeline.read().expect("timeline lock");
    let matches = |e: &&LabEvent| {
        q.since
            .as_deref()
            .is_none_or(|since| e.at.as_str() >= since)
            && q.group
                .as_deref()
                .is_none_or(|g| group_of(e) == Some(g) || is_mark(e))
            && q.instance
                .as_deref()
                .is_none_or(|i| e.instance == i || is_mark(e))
            && q.component.as_deref().is_none_or(|c| e.component == c)
            && kinds.as_ref().is_none_or(|k| k.contains(&e.kind.as_str()))
    };
    let all: Vec<&LabEvent> = t.events.iter().filter(matches).collect();
    let limit = q.limit.clamp(1, 5000);
    let events: Vec<&LabEvent> = all[all.len().saturating_sub(limit)..].to_vec();
    // Groups: the last event, topic and instances of each lab-consumer group.
    let mut groups: BTreeMap<&str, (String, Option<String>, std::collections::BTreeSet<&str>)> =
        BTreeMap::new();
    for e in t
        .events
        .iter()
        .filter(|e| e.component == ex11_common::evidence::LAB_CONSUMER)
    {
        if let Some(g) = group_of(e) {
            let entry = groups.entry(g).or_default();
            entry.0 = e.at.clone();
            if e.kind == "joined"
                && let Some(topic) = e.details.get("topic").and_then(Value::as_str)
            {
                entry.1 = Some(topic.to_owned());
            }
            entry.2.insert(e.instance.as_str());
        }
    }
    let mut groups: Vec<Value> = groups
        .into_iter()
        .map(|(g, (last, topic, inst))| json!({"group": g, "last_at": last, "topic": topic, "instances": inst}))
        .collect();
    groups.sort_by(|a, b| b["last_at"].as_str().cmp(&a["last_at"].as_str()));
    Ok(Json(json!({
        "events": events,
        "matching": all.len(),
        "groups": groups,
        "buffer": {
            "events": t.events.len(),
            "max": TIMELINE_MAX,
            "from": t.events.front().map(|e| e.at.clone()),
            "dropped_until": t.dropped_until,
        },
    })))
}

#[derive(Debug, Deserialize)]
pub struct EvidenceQuery {
    pub group: String,
    /// Default: the topic of the group's last `joined` event.
    pub topic: Option<String>,
}

/// `GET /api/lab/evidence`: what the timeline proves about a lab consumers'
/// group (DESIGN §7.5): per partition the duplicates, gaps, owners and moves.
pub async fn evidence(
    _: Viewer,
    State(s): State<Shared>,
    Query(q): Query<EvidenceQuery>,
) -> Result<Json<Value>, ApiError> {
    if !q
        .group
        .starts_with(ex11_common::control::LAB_CONSUMER_GROUP_PREFIX)
    {
        return Err(ApiError::BadRequest(format!(
            "{} is not a lab consumers' group ({}.*)",
            q.group,
            ex11_common::control::LAB_CONSUMER_GROUP_PREFIX
        )));
    }
    let (events, dropped_until): (Vec<LabEvent>, Option<String>) = {
        let t = s.lab.timeline.read().expect("timeline lock");
        (
            t.events
                .iter()
                .filter(|e| {
                    e.component == ex11_common::evidence::LAB_CONSUMER
                        && group_of(e) == Some(q.group.as_str())
                })
                .cloned()
                .collect(),
            t.dropped_until.clone(),
        )
    };
    let topic = q
        .topic
        .clone()
        .or_else(|| {
            events
                .iter()
                .rev()
                .filter(|e| e.kind == "joined")
                .find_map(|e| e.details.get("topic")?.as_str().map(str::to_owned))
        })
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "no lab consumer joined {} in the console's timeline",
                q.group
            ))
        })?;
    let meta = s
        .kafka
        .topic(&topic)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("topic {topic}")))?;
    let marks: BTreeMap<i32, (i64, i64)> = s
        .kafka
        .watermarks(&topic, meta.partitions.iter().map(|p| p.id).collect())
        .await?
        .into_iter()
        .map(|(p, lo, hi)| (p, (lo, hi)))
        .collect();
    let analysis = ex11_common::evidence::analyse(&events, &q.group, &topic, &marks);
    let first = events.first().map(|e| e.at.clone());
    // Complete when a join is retained and nothing the console dropped is as recent as the group's first event.
    let complete = events.iter().any(|e| e.kind == "joined")
        && dropped_until
            .as_deref()
            .is_none_or(|d| first.as_deref().is_some_and(|f| d < f));
    Ok(Json(json!({
        "evidence": analysis,
        "first_event": first,
        "last_event": events.last().map(|e| e.at.clone()),
        "complete": complete,
    })))
}

// ---------------------------------------------------------------- brokers (K.4b, read-only)

/// `GET /api/lab/brokers`: the Lab's read-only broker panel: the Cluster view's
/// brokers and quorum, and per broker the example's leaders, replicas and ISR
/// memberships, with every under-replicated or offline ex11 partition.
/// Stopping a broker stays an experiment-script action (DESIGN §11.1).
pub async fn brokers(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let (cluster, md) = tokio::join!(crate::api::cluster_view(&s), s.kafka.cluster());
    let (cluster, md) = (cluster?, md?);
    let mut per: BTreeMap<i32, (u32, u32, u32)> =
        md.brokers.iter().map(|b| (b.id, (0, 0, 0))).collect();
    let (mut under, mut offline, mut partitions) = (Vec::new(), Vec::new(), 0usize);
    for t in md
        .topics
        .iter()
        .filter(|t| t.name.starts_with(topics::PREFIX))
    {
        for p in &t.partitions {
            partitions += 1;
            if let Some(e) = per.get_mut(&p.leader) {
                e.0 += 1;
            }
            for r in &p.replicas {
                if let Some(e) = per.get_mut(r) {
                    e.1 += 1;
                    if p.isr.contains(r) {
                        e.2 += 1;
                    }
                }
            }
            let row = json!({"topic": t.name, "partition": p.id, "leader": p.leader,
                             "replicas": p.replicas, "isr": p.isr});
            if p.leader < 0 {
                offline.push(row);
            } else if p.isr.len() < p.replicas.len() {
                under.push(row);
            }
        }
    }
    Ok(Json(json!({
        "cluster": cluster,
        "ex11": {
            "topics": md.topics.iter().filter(|t| t.name.starts_with(topics::PREFIX)).count(),
            "partitions": partitions,
            "brokers": per.iter().map(|(id, (l, r, i))| json!({"id": id, "leaders": l, "replicas": r, "in_isr": i})).collect::<Vec<_>>(),
            "under_replicated": under,
            "offline": offline,
        },
        "stop_a_broker": "an experiment-script action on the shared cluster (EX11_DISRUPTIVE=1, DESIGN §11.1; K.6b)",
    })))
}

// ---------------------------------------------------------------- markers (K.4b)

#[derive(Debug, Deserialize)]
pub struct MarkerRequest {
    pub label: String,
}

/// `POST /api/lab/markers`: a labelled marker on the timeline (an experiment's
/// step that isn't a Lab action, e.g. a pod deleted with kubectl).
pub async fn marker(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<MarkerRequest>,
) -> Result<Json<Value>, ApiError> {
    let act = Action {
        name: "lab-marker",
        target: "lab/timeline".into(),
        parameters: json!({"label": req.label}),
    };
    let by = user.username.clone();
    audited(&s, &user, act, async {
        let label = req.label.trim();
        if label.is_empty() || label.chars().count() > 200 {
            return Err(ApiError::BadRequest("a label of 1-200 characters".into()));
        }
        timeline_event(&s, &by, "marker", json!({"label": label})).await?;
        Ok(Done {
            before: None,
            after: Some(json!({"label": label})),
            body: json!({"label": label}),
        })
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
                let spec = merge(&json!({}), p.patch.as_object().unwrap());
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
    fn spark_bars_specs_follow_the_jobs_rules() {
        let spark = components()
            .into_iter()
            .find(|c| c.name == crate::spark::COMPONENT)
            .unwrap();
        let before = (spark.desired)(&json!({})).unwrap();
        assert_eq!(before["checkpoint"], "main");
        assert!((spark.desired)(&json!({"max_offsets_per_trigger": 99})).is_err());
        assert!((spark.desired)(&json!({"checkpoint": "../platform"})).is_err());
        assert!((spark.desired)(&json!({"checkpoint": "-x"})).is_err());
        let fresh =
            (spark.desired)(&json!({"checkpoint": "r2-latest", "starting_offsets": "latest"}))
                .unwrap();
        assert_eq!(disruptive_changes(&spark, &before, &fresh), ["checkpoint"]);
        let bounded = (spark.desired)(&json!({"max_offsets_per_trigger": 500})).unwrap();
        assert!(disruptive_changes(&spark, &before, &bounded).is_empty());
    }

    #[test]
    fn generations_survive_a_tombstone_and_follow_observed_ones() {
        let lab = Lab::new(true).unwrap();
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

    #[test]
    fn lab_consumer_instances_share_one_generation_sequence() {
        let lab = Lab::new(true).unwrap();
        let rec = |g: u64, spec: Value| {
            serde_json::to_vec(
                &json!({"component": "lab-consumer", "kind": "spec", "generation": g,
                "updated_at": "2026-12-21T17:00:00.000000Z", "updated_by": "t", "spec": spec}),
            )
            .unwrap()
        };
        lab.apply_control(
            "lab-consumer",
            Some(&rec(
                4,
                json!({"group": "ex11.lab-consumer.g6", "processing_delay_ms": 2}),
            )),
            None,
            10,
        );
        lab.apply_control(
            "lab-consumer/1",
            Some(&rec(7, json!({"state": "running"}))),
            None,
            11,
        );
        // Out of range (8 instances) and not an ordinal: ignored.
        lab.apply_control("lab-consumer/9", Some(&rec(9, json!({}))), None, 12);
        lab.apply_control("lab-consumer/x", Some(&rec(9, json!({}))), None, 13);
        assert_eq!(lab.next_generation("lab-consumer"), 8);
        assert_eq!(lab.current_key("lab-consumer/1").unwrap().generation, 7);
        let status = |inst: &str, g: u64| {
            serde_json::to_vec(&json!({"component": "lab-consumer", "instance": inst,
                "updated_at": "2026-12-21T17:00:01.000000Z", "kind": "status",
                "observed_generation": g, "phase": "running", "effective": {}}))
            .unwrap()
        };
        // Instance 1 applies max(4, 7); instance 0 (no overrides) the shared 4.
        lab.apply_state(
            "lab-consumer/lab-consumer-1",
            Some(&status("lab-consumer-1", 7)),
        );
        lab.apply_state(
            "lab-consumer/lab-consumer-0",
            Some(&status("lab-consumer-0", 4)),
        );
        let c = lab
            .components
            .iter()
            .find(|c| c.name == "lab-consumer")
            .unwrap();
        let v = component_view(&lab, c);
        let inst = |n: u64| {
            v["instances"]
                .as_array()
                .unwrap()
                .iter()
                .find(|i| i["ordinal"] == n)
                .unwrap()
                .clone()
        };
        assert_eq!(
            (inst(0)["in_sync"].clone(), inst(1)["in_sync"].clone()),
            (json!(true), json!(true))
        );
        // The instance's desired state: its override over the shared spec over the Git defaults.
        let d = &inst(1)["desired"];
        assert_eq!(
            (d["state"].clone(), d["processing_delay_ms"].clone()),
            (json!("running"), json!(2))
        );
        assert_eq!(inst(0)["desired"]["state"], json!("stopped"));
        // A tombstone of the instance key keeps the sequence going.
        lab.apply_control("lab-consumer/1", None, Some(8), 14);
        assert_eq!(lab.next_generation("lab-consumer"), 9);
        assert!(lab.current_key("lab-consumer/1").unwrap().reset);
    }

    #[test]
    fn lab_consumer_specs_follow_the_consumers_rules() {
        let c = components()
            .into_iter()
            .find(|c| c.name == "lab-consumer")
            .unwrap();
        assert!((c.desired)(&json!({"group": "ex11.lake-sink"})).is_err());
        assert!((c.desired)(&json!({"group": "ex11.lab-consumer.reader"})).is_err());
        assert!((c.desired)(&json!({"topic": "app-events"})).is_err());
        // librdkafka: max.poll.interval.ms >= session.timeout.ms with the classic protocol only.
        let tight = json!({"session_timeout_ms": 30000, "max_poll_interval_ms": 10000});
        assert!(
            (c.desired)(&tight)
                .unwrap_err()
                .contains("max_poll_interval_ms")
        );
        assert!((c.desired)(&overlay(&tight, &json!({"group_protocol": "consumer"}))).is_ok());
        // Transactions write <topic>.out, a scratch topic.
        assert!((c.desired)(&json!({"commit": "transactional"})).is_err());
        assert!(
            (c.desired)(&json!({"commit": "transactional", "topic": "ex11.scratch.g6"})).is_ok()
        );
    }

    #[test]
    fn runs_track_their_record_and_progress() {
        let lab = Lab::new(true).unwrap();
        assert!(run_id_ok("g6-20261221t180000z") && !run_id_ok("G6") && !run_id_ok(""));
        let rec = serde_json::to_vec(
            &json!({"component": "market-sim", "kind": "run", "generation": 0,
            "updated_at": "2026-12-21T17:00:00.000000Z", "updated_by": "t",
            "spec": {"count": 100000, "target": "ex11.scratch.g6"}}),
        )
        .unwrap();
        lab.apply_control("market-sim/run/g6", Some(&rec), None, 3);
        let state = |phase: &str, g: u64| {
            serde_json::to_vec(&json!({"component": "market-sim", "instance": "market-sim-0",
                "updated_at": "2026-12-21T17:00:05.000000Z", "kind": "run", "run_id": "g6",
                "target": "ex11.scratch.g6", "count": 100000, "published": 100000, "delivered": 100000,
                "phase": phase, "started_at": "2026-12-21T17:00:00.000000Z",
                "message": format!("generation={g}")}))
            .unwrap()
        };
        lab.apply_state("market-sim/run/g6", Some(&state("running", 0)));
        let r = runs_view(&lab).remove(0);
        assert!(!run_ended(&r));
        assert_eq!(lab.next_run_generation("g6"), 1);
        lab.apply_state("market-sim/run/g6", Some(&state("done", 0)));
        assert!(run_ended(&runs_view(&lab)[0]));
        // A cancel is a tombstone: ended, and the next start is a new generation.
        lab.apply_control("market-sim/run/g6", None, Some(1), 4);
        assert!(run_ended(&runs_view(&lab)[0]));
        assert_eq!(lab.next_run_generation("g6"), 2);
        // Runs don't touch market-sim's own spec generation.
        assert_eq!(lab.next_generation("market-sim"), 0);
    }
}
