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
