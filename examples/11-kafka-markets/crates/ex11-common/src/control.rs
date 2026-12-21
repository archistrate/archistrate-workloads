//! The lab's control plane (DESIGN §6, D55): desired state on the compacted
//! `ex11.lab.control.v1` (spec), observed state on the compacted
//! `ex11.lab.state.v1` (status), as in Kubernetes.
//!
//! Control keys: `<component>` (its spec) and `<component>/run/<run-id>` (a
//! bounded run). State keys: `<component>/<instance>` (status),
//! `<component>/<instance>/day` (the day record a restart replays from) and
//! `<component>/run/<run-id>` (run progress).

use rdkafka::message::Headers;
use serde::{Deserialize, Serialize};

use crate::kafka::Acks;

/// A tombstone on a spec key resets the component to its Git defaults. It has no
/// value to carry `generation`, so the writer puts it in this header (decimal),
/// and the reset is reported like any other generation (K.3b).
pub const GENERATION_HEADER: &str = "ex11_generation";

/// The generation in a record's [`GENERATION_HEADER`], if any.
pub fn header_generation<H: Headers>(headers: Option<&H>) -> Option<u64> {
    headers?
        .iter()
        .find(|h| h.key == GENERATION_HEADER)
        .and_then(|h| std::str::from_utf8(h.value?).ok()?.parse().ok())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ControlKind {
    Spec,
    Run,
}

/// The value of a control record. `spec` is the component's spec or a run spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControlRecord {
    pub component: String,
    pub kind: ControlKind,
    /// Increases with every write of the key; status reports `observed_generation`.
    pub generation: u64,
    pub updated_at: String,
    pub updated_by: String,
    pub spec: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Delivery {
    AtMostOnce,
    AtLeastOnce,
    Idempotent,
    Transactional,
}

impl Delivery {
    /// The acks this mode implies (DESIGN §3.1 "Delivery modes and checkpoints").
    pub fn acks(self) -> Acks {
        match self {
            Delivery::AtMostOnce => Acks::Zero,
            _ => Acks::All,
        }
    }

    pub fn idempotent(self) -> bool {
        matches!(self, Delivery::Idempotent | Delivery::Transactional)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Partitioner {
    #[serde(rename = "murmur2_random")]
    Murmur2Random,
    #[serde(rename = "sector")]
    Sector,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyMode {
    /// key = `security_id` (★).
    #[serde(rename = "security_id")]
    SecurityId,
    /// Null keys: the producer's sticky partitioner spreads a security over every partition.
    #[serde(rename = "none")]
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SkewMode {
    None,
    HotKey,
    Sector,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Skew {
    pub mode: SkewMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hot_share: Option<f64>,
}

/// `market-sim`'s spec. Every field is optional: a missing field means the Git
/// default (`crates/market-sim/config/default.toml`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MarketSimSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acks: Option<Acks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linger_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioner: Option<Partitioner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_mode: Option<KeyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skew: Option<Skew>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_max_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ooo_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poison_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_share: Option<f64>,
}

/// A consumer group's protocol: `classic` (★) or KIP-848's `consumer`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupProtocol {
    #[default]
    Classic,
    Consumer,
}

impl GroupProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            GroupProtocol::Classic => "classic",
            GroupProtocol::Consumer => "consumer",
        }
    }
}

/// The client-side assignor of the classic protocol (the consumer protocol assigns on the broker).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Assignor {
    #[default]
    #[serde(rename = "cooperative-sticky")]
    CooperativeSticky,
    #[serde(rename = "range")]
    Range,
    #[serde(rename = "roundrobin")]
    RoundRobin,
}

impl Assignor {
    /// librdkafka's `partition.assignment.strategy` value.
    pub fn as_str(self) -> &'static str {
        match self {
            Assignor::CooperativeSticky => "cooperative-sticky",
            Assignor::Range => "range",
            Assignor::RoundRobin => "roundrobin",
        }
    }
}

/// lake-sink's spec (DESIGN §5.1, §7.1). A missing field means the Git default ([`LakeSinkKnobs::default`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LakeSinkSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_records: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_delay_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_queue: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotes: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_protocol: Option<GroupProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignor: Option<Assignor>,
}

/// lake-sink's effective settings: the Git defaults with the spec applied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakeSinkKnobs {
    /// `false` pauses every assigned partition; the sink stays in its group.
    pub running: bool,
    /// A batch closes at the first record whose offset reaches `first + max_records`.
    pub max_records: u32,
    /// ... or whose record timestamp crosses a `rotate_s` boundary (record time, never wall clock).
    pub rotate_s: u32,
    /// A sleep before each upload: a slow sink (experiment B4).
    pub upload_delay_ms: u32,
    /// Closed batches waiting for upload; when full, the sink pauses its partitions.
    pub upload_queue: u32,
    /// Also sink quotes (trades always).
    pub quotes: bool,
    pub group_protocol: GroupProtocol,
    pub assignor: Assignor,
}

impl Default for LakeSinkKnobs {
    fn default() -> Self {
        Self {
            running: true,
            max_records: 50_000,
            rotate_s: 300,
            upload_delay_ms: 0,
            upload_queue: 4,
            quotes: false,
            group_protocol: GroupProtocol::Classic,
            assignor: Assignor::CooperativeSticky,
        }
    }
}

fn in_range(name: &str, v: u32, min: u32, max: u32) -> Result<u32, String> {
    if (min..=max).contains(&v) {
        Ok(v)
    } else {
        Err(format!("{name} must be in {min}..={max} (got {v})"))
    }
}

impl LakeSinkKnobs {
    /// The spec applied to these settings; the ranges are `control.v1.json`'s.
    pub fn apply(&self, s: &LakeSinkSpec) -> Result<Self, String> {
        Ok(Self {
            running: s.running.unwrap_or(self.running),
            max_records: in_range(
                "max_records",
                s.max_records.unwrap_or(self.max_records),
                100,
                100_000,
            )?,
            rotate_s: in_range("rotate_s", s.rotate_s.unwrap_or(self.rotate_s), 10, 3600)?,
            upload_delay_ms: in_range(
                "upload_delay_ms",
                s.upload_delay_ms.unwrap_or(self.upload_delay_ms),
                0,
                60_000,
            )?,
            upload_queue: in_range(
                "upload_queue",
                s.upload_queue.unwrap_or(self.upload_queue),
                1,
                16,
            )?,
            quotes: s.quotes.unwrap_or(self.quotes),
            group_protocol: s.group_protocol.unwrap_or(self.group_protocol),
            assignor: s.assignor.unwrap_or(self.assignor),
        })
    }

    /// Settings that need a new consumer (and so a rebalance) when they change.
    pub fn consumer_changes(&self, other: &Self) -> bool {
        (self.quotes, self.group_protocol, self.assignor)
            != (other.quotes, other.group_protocol, other.assignor)
    }
}

/// market-auditor's spec (DESIGN §5.1, §7.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AuditorSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    /// A new value (the Lab's button writes the time) rebuilds the view from the
    /// start of the simulated day.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_view: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditorKnobs {
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_view: Option<String>,
}

impl Default for AuditorKnobs {
    fn default() -> Self {
        Self {
            running: true,
            reset_view: None,
        }
    }
}

impl AuditorKnobs {
    pub fn apply(&self, s: &AuditorSpec) -> Result<Self, String> {
        Ok(Self {
            running: s.running.unwrap_or(self.running),
            reset_view: s.reset_view.clone().or_else(|| self.reset_view.clone()),
        })
    }
}

/// `max` or a wall-clock rate in events per second.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Pace {
    Max(MaxPace),
    Rate(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MaxPace {
    Max,
}

/// A bounded run: publish exactly `count` deterministic trades into `target`
/// (DESIGN §3.1 "Bounded runs").
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSpec {
    pub count: u64,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pace: Option<Pace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_mode: Option<KeyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acks: Option<Acks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linger_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioner: Option<Partitioner>,
}

/// The value of a state record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateRecord {
    pub component: String,
    pub instance: String,
    pub updated_at: String,
    #[serde(flatten)]
    pub body: StateBody,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum StateBody {
    Status(Status),
    Day(DayState),
    Run(RunState),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    Starting,
    Running,
    /// Between sessions (no trades or quotes).
    Night,
    Stopped,
    /// A consumer that `pause()`d its partitions: still in its group, lag grows.
    Paused,
    Done,
    Failed,
    Cancelled,
    Error,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimPosition {
    pub sim_date: String,
    pub step: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sim_time: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Rates {
    pub events_per_s: f64,
    pub trades_per_s: f64,
    pub quotes_per_s: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Totals {
    pub trades: u64,
    pub quotes: u64,
    pub instruments: u64,
    pub poison: u64,
    pub delivery_errors: u64,
}

/// A component instance's observed state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub observed_generation: u64,
    pub phase: Phase,
    /// The effective spec: Git defaults plus the control record.
    pub effective: serde_json::Value,
    /// Hash of everything that determines the events; two runs are comparable when it matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_hash: Option<String>,
    /// Where the simulation is now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<SimPosition>,
    /// The last step whose events are safe (delivery modes, DESIGN §3.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<SimPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rates: Option<Rates>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub totals: Option<Totals>,
    /// Spec changes accepted but not applied yet (e.g. `universe` waits for the next day).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub pending: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Consumers (K.4+): group, partitions, lag and counters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer: Option<Box<ConsumerStatus>>,
}

/// What a consumer reports next to its phase (lake-sink, market-auditor; K.4+).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConsumerStatus {
    /// The consumer group; `None` for `assign`-only readers (the auditor).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// `classic/cooperative-sticky`, `consumer`, or `assign`.
    pub protocol: String,
    /// The partitions are paused: by the spec, or by backpressure.
    pub paused: bool,
    /// Paused because the upload queue is full (not by the spec).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backpressure: bool,
    /// Σ lag over the assigned partitions (high watermark − committed, or − position for readers).
    pub lag: i64,
    pub partitions: Vec<PartitionStatus>,
    /// Component counters, e.g. `records`, `batches`, `objects`, `gaps`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub totals: std::collections::BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PartitionStatus {
    pub topic: String,
    pub partition: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lag: Option<i64>,
    /// The open (not yet uploaded) batch: its first offset and record count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_first: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_records: Option<u64>,
}

/// What a restart needs to replay the current simulated day: its opening
/// prices and the generation parameters in force from each step on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DayState {
    pub sim_date: String,
    pub seed: u64,
    pub universe: u32,
    pub open_px: Vec<f64>,
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Segment {
    pub from_step: u32,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunState {
    pub run_id: String,
    pub target: String,
    pub count: u64,
    /// Records handed to the producer.
    pub published: u64,
    /// Records acknowledged (or sent, for acks=0); a restart resumes here.
    pub delivered: u64,
    pub phase: Phase,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Control and state keys.
pub mod keys {
    pub fn spec(component: &str) -> String {
        component.to_owned()
    }
    pub fn run(component: &str, run_id: &str) -> String {
        format!("{component}/run/{run_id}")
    }
    pub fn status(component: &str, instance: &str) -> String {
        format!("{component}/{instance}")
    }
    pub fn day(component: &str, instance: &str) -> String {
        format!("{component}/{instance}/day")
    }
    /// `<component>/run/<run-id>` → `run-id`.
    pub fn run_id<'a>(component: &str, key: &'a str) -> Option<&'a str> {
        key.strip_prefix(component)?
            .strip_prefix("/run/")
            .filter(|id| !id.is_empty())
    }
}
