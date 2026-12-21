//! CloudEvents Kafka protocol binding 1.0, binary content mode (workloads ADR 0003,
//! decision 8). The value stays a self-contained JSON payload; the headers let
//! routers and tracing work without parsing it.

use rdkafka::message::{Header, OwnedHeaders};

/// Where the schemas live; `ce_dataschema` is `<base>/<file>`.
pub const SCHEMA_BASE: &str = "https://github.com/archistrate/archistrate-workloads/blob/main/examples/11-kafka-markets/schemas";

/// The CloudEvents attributes of one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudEvent<'a> {
    /// `ce_id`: the deterministic event id, also the dedup key.
    pub id: &'a str,
    /// `ce_source`, e.g. `/ex-11-kafka-markets/market-sim/market-sim-0`.
    pub source: &'a str,
    /// `ce_type`, e.g. `dev.archistrate.ex11.markets.trade.v1`.
    pub ty: &'a str,
    /// `ce_time`: the event time (simulated for market data).
    pub time: &'a str,
    /// Schema file name under [`SCHEMA_BASE`], e.g. `trade.v1.json`.
    pub schema: &'a str,
}

impl CloudEvent<'_> {
    /// The headers as `(name, value)` pairs, in a fixed order.
    pub fn pairs(&self) -> Vec<(&'static str, String)> {
        vec![
            ("ce_specversion", "1.0".to_owned()),
            ("ce_id", self.id.to_owned()),
            ("ce_source", self.source.to_owned()),
            ("ce_type", self.ty.to_owned()),
            ("ce_time", self.time.to_owned()),
            ("ce_dataschema", format!("{SCHEMA_BASE}/{}", self.schema)),
            ("content-type", "application/json".to_owned()),
        ]
    }

    pub fn headers(&self) -> OwnedHeaders {
        self.pairs()
            .into_iter()
            .fold(OwnedHeaders::new_with_capacity(7), |h, (key, value)| {
                h.insert(Header {
                    key,
                    value: Some(value.as_bytes()),
                })
            })
    }
}

/// `ce_type` of an ex11 entity: `dev.archistrate.ex11.<domain>.<entity>.v<major>`.
pub fn ce_type(domain: &str, entity: &str, major: u32) -> String {
    format!("dev.archistrate.ex11.{domain}.{entity}.v{major}")
}
