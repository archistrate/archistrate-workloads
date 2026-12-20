//! Payloads of the market topics and the lab timeline (DESIGN §3.3). Each type
//! has a JSON Schema in `schemas/` and round-trips its valid fixtures.
//!
//! Prices are JSON numbers with at most 4 decimals (`multipleOf: 0.0001`), so
//! consumers can read them as `DECIMAL(18,4)` and OHLC reconciles exactly.

use serde::{Deserialize, Serialize};

/// Fields every market event carries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Meta {
    /// Stable instance name, e.g. `market-sim-0`.
    pub producer_id: String,
    /// Per producer, key, topic and `sim_date`, from 1.
    pub seq: u64,
    /// The simulated business day (`YYYY-MM-DD`).
    pub sim_date: String,
    /// Simulated time of the event.
    pub event_time: String,
    /// Wall clock at `produce()`; also the record timestamp.
    pub ingest_time: String,
    /// `<producer_id>:<entity>:<security_id>:<sim_date>:<seq>`; the dedup key and `ce_id`.
    pub event_id: String,
}

impl Meta {
    pub fn event_id(
        producer_id: &str,
        entity: &str,
        security_id: &str,
        sim_date: &str,
        seq: u64,
    ) -> String {
        format!("{producer_id}:{entity}:{security_id}:{sim_date}:{seq}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    #[serde(rename = "B")]
    Buy,
    #[serde(rename = "S")]
    Sell,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    #[serde(flatten)]
    pub meta: Meta,
    pub security_id: String,
    pub ticker: String,
    pub price: f64,
    pub size: u64,
    pub side: Side,
    pub venue: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Quote {
    #[serde(flatten)]
    pub meta: Meta,
    pub security_id: String,
    pub ticker: String,
    pub bid_px: f64,
    pub bid_sz: u64,
    pub ask_px: f64,
    pub ask_sz: u64,
}

/// The 11 GICS-style sectors of the factor model (index = factor 1..=11).
pub const SECTORS: [&str; 11] = [
    "energy",
    "materials",
    "industrials",
    "consumer-discretionary",
    "consumer-staples",
    "health-care",
    "financials",
    "information-technology",
    "communication-services",
    "utilities",
    "real-estate",
];

/// Reference data, published to the compacted instruments topic once per
/// simulated day. A tombstone (null value) delists the instrument.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Instrument {
    #[serde(flatten)]
    pub meta: Meta,
    pub security_id: String,
    pub ticker: String,
    pub name: String,
    pub sector: String,
    pub tier: u8,
    pub tick_size: f64,
    pub lot_size: u32,
    pub currency: String,
    pub active: bool,
}

/// One-minute OHLCV + VWAP bar (Spark output, K.5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Bar1m {
    pub producer_id: String,
    pub security_id: String,
    pub window_start: String,
    pub window_end: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: u64,
    pub vwap: f64,
    pub trade_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sim_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest_time: Option<String>,
}

/// One entry of the lab timeline `ex11.lab.events.v1`: starts, stops, crashes,
/// rebalances, commits, processed ranges, producer errors, run progress.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabEvent {
    pub component: String,
    pub instance: String,
    /// Wall clock.
    pub at: String,
    /// Kebab-case kind, e.g. `started`, `spec-applied`, `day-started`, `run-finished`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sim_time: Option<String>,
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub details: serde_json::Value,
}

/// One admin action of the console (K.3), written to `ex11.lab.audit.v1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub at: String,
    pub sub: String,
    pub username: String,
    pub roles: Vec<String>,
    pub action: String,
    pub target: String,
    #[serde(default)]
    pub parameters: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<serde_json::Value>,
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Round to the 4-decimal price grid, so the JSON number has at most 4 decimals.
pub fn px4(x: f64) -> f64 {
    (x * 10_000.0).round() / 10_000.0
}
